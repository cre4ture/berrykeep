package io.berrykeep.android.data

import android.os.SystemClock
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import org.json.JSONArray
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class RustSafBridgeInstrumentationTest {
    private val appContext by lazy { ApplicationProvider.getApplicationContext<android.content.Context>() }
    private val treeUriString by lazy { TestTreeDocumentsProvider.treeUri().toString() }

    @Before
    fun setUp() {
        TestTreeDocumentsProvider.resetRoot(appContext)
        RustSafBridge.initialize(appContext)
    }

    @Test
    fun nativeOutputFailuresRetainJavaDetailsAndDoNotGetReplacedByAbortFailures() {
        listOf("write", "flush", "finish", "abort").forEach { operation ->
            val output = FailingOutputStream(operation)
            val error = assertThrows(RuntimeException::class.java) {
                RustClientTestBridge.exerciseSafOutputStream(output, operation)
            }
            assertTrue(error.message.orEmpty(), error.message.orEmpty().contains("$operation failure"))
            assertTrue(error.message.orEmpty().contains(
                if (operation == "write") "SecurityException" else "IOException",
            ))
            if (operation != "abort") {
                assertFalse(error.message.orEmpty().contains("abort failure"))
            }
            assertEquals(if (operation == "finish") 0 else 1, output.abortCount.get())
        }
    }

    private class FailingOutputStream(private val operation: String) : java.io.OutputStream() {
        val abortCount = java.util.concurrent.atomic.AtomicInteger()
        override fun write(value: Int) {
            if (operation == "write") throw SecurityException("write failure")
        }
        override fun flush() {
            if (operation == "flush") throw java.io.IOException("flush failure")
        }
        override fun close() {
            if (operation == "finish") throw java.io.IOException("finish failure")
        }
        fun abort() {
            abortCount.incrementAndGet()
            throw java.io.IOException("abort failure")
        }
    }

    @Test
    fun nativeInputCleanupFailurePreservesCompletedFingerprint() {
        val bytes = byteArrayOf(1, 2, 3)
        val expected = RustClientTestBridge.fingerprintSafInputStream(bytes.inputStream(), bytes.size.toLong())
        val closeCount = java.util.concurrent.atomic.AtomicInteger()
        val input = object : java.io.ByteArrayInputStream(bytes) {
            override fun close() {
                closeCount.incrementAndGet()
                throw java.io.IOException("secondary close failure")
            }
        }
        assertEquals(expected, RustClientTestBridge.fingerprintSafInputStream(input, bytes.size.toLong()))
        assertEquals(1, closeCount.get())
    }

    @Test
    fun nativeInputFailureClearsPendingExceptionBeforeReaderCleanup() {
        val input = object : java.io.InputStream() {
            override fun read(): Int = throw SecurityException("primary read failure")
        }
        val error = assertThrows(RuntimeException::class.java) {
            RustClientTestBridge.readSafInputStream(input)
        }
        assertTrue(error.message.orEmpty(), error.message.orEmpty().contains("SecurityException"))
        assertTrue(error.message.orEmpty().contains("primary read failure"))
        assertFalse(error.message.orEmpty(), error.message.orEmpty().contains("pending Java exception"))
    }

    @Test
    fun nativeInputCleanupPreservesPrimaryReadErrorAndStillClosesStream() {
        val closeCount = java.util.concurrent.atomic.AtomicInteger()
        val input = object : java.io.InputStream() {
            override fun read(): Int = throw SecurityException("primary read failure")
            override fun close() {
                closeCount.incrementAndGet()
                throw java.io.IOException("secondary close failure")
            }
        }
        val error = assertThrows(RuntimeException::class.java) {
            RustClientTestBridge.fingerprintSafInputStream(input, 1)
        }
        assertTrue(error.message.orEmpty().contains("primary read failure"))
        assertFalse(error.message.orEmpty().contains("secondary close failure"))
        assertEquals(1, closeCount.get())
    }

    @Test
    fun nativeScanContainsSecurityExceptionAndCanScanAgainOnSameThread() {
        TestTreeDocumentsProvider.seedFile(appContext, "hello.txt", "hello".toByteArray())
        TestTreeDocumentsProvider.failNextChildQueryWithSecurityException()

        val result = org.json.JSONObject(RustClientTestBridge.scanSafTreeAfterJavaException(treeUriString))

        assertTrue(result.getString("error").contains("SecurityException"))
        assertTrue(result.getString("error").contains("Injected revoked folder access"))
        assertTrue(snapshotPaths(result.getString("snapshot")).contains("hello.txt"))
    }

    @Test
    fun listTreeSnapshot_andFileRoundTrip_workAgainstDocumentsProvider() {
        TestTreeDocumentsProvider.seedFile(appContext, "seed/hello.txt", "hello".toByteArray())
        TestTreeDocumentsProvider.seedFile(appContext, ".thumbnails/skip.jpg", byteArrayOf(1, 2, 3))

        val initialPaths = snapshotPaths(RustSafBridge.listTreeSnapshot(treeUriString))
        assertTrue(initialPaths.contains("seed"))
        assertTrue(initialPaths.contains("seed/hello.txt"))
        assertFalse(initialPaths.contains(".thumbnails"))
        assertFalse(initialPaths.contains(".thumbnails/skip.jpg"))

        RustSafBridge.ensureTreeDirectory(treeUriString, "nested/camera")
        RustSafBridge.openTreeFileOutput(treeUriString, "nested/camera/new.txt").use { output ->
            output.write("from-test".toByteArray())
        }

        val bytes = RustSafBridge.openTreeFileInput(treeUriString, "nested/camera/new.txt").use { input ->
            input.readBytes()
        }
        assertArrayEquals("from-test".toByteArray(), bytes)

        val afterWritePaths = snapshotPaths(RustSafBridge.listTreeSnapshot(treeUriString))
        assertTrue(afterWritePaths.contains("nested"))
        assertTrue(afterWritePaths.contains("nested/camera"))
        assertTrue(afterWritePaths.contains("nested/camera/new.txt"))

        assertTrue(RustSafBridge.deleteTreePath(treeUriString, "nested/camera/new.txt"))
        val afterDeletePaths = snapshotPaths(RustSafBridge.listTreeSnapshot(treeUriString))
        assertFalse(afterDeletePaths.contains("nested/camera/new.txt"))
    }

    @Test
    fun contentObserverVersion_incrementsAfterTreeMutation() {
        RustSafBridge.prepareTreeObserver(treeUriString)
        try {
            RustSafBridge.listTreeSnapshot(treeUriString)
            val before = RustSafBridge.getTreeChangeVersion(treeUriString)

            RustSafBridge.openTreeFileOutput(treeUriString, "observer/new-file.txt").use { output ->
                output.write("observer".toByteArray())
            }

            assertTrue(waitForTreeVersionGreaterThan(before))
        } finally {
            RustSafBridge.releaseTreeObserver(treeUriString)
        }
    }

    @Test
    fun transactionalWrite_preservesOldBytesUntilCloseThenReplacesTarget() {
        TestTreeDocumentsProvider.seedFile(appContext, "existing.txt", "old".toByteArray())

        val output = RustSafBridge.openTreeFileOutput(treeUriString, "existing.txt")
        output.write("new".toByteArray())

        assertArrayEquals("old".toByteArray(), readTreeFile("existing.txt"))
        assertTrue(temporaryPaths().isNotEmpty())

        output.close()

        assertArrayEquals("new".toByteArray(), readTreeFile("existing.txt"))
        assertTrue(temporaryPaths().isEmpty())
    }

    @Test
    fun transactionalWrite_renameCommitFailureRestoresTargetAndCleansTemporaryDocuments() {
        TestTreeDocumentsProvider.seedFile(appContext, "existing.txt", "old".toByteArray())
        val output = RustSafBridge.openTreeFileOutput(treeUriString, "existing.txt")
        output.write("new".toByteArray())
        TestTreeDocumentsProvider.failNextRenameTo("existing.txt")

        assertThrows(java.io.IOException::class.java) {
            output.close()
        }

        assertArrayEquals("old".toByteArray(), readTreeFile("existing.txt"))
        assertTrue(temporaryPaths().isEmpty())
    }

    private fun snapshotPaths(snapshotJson: String): Set<String> {
        val array = JSONArray(snapshotJson)
        val result = linkedSetOf<String>()
        for (index in 0 until array.length()) {
            result += array.getJSONObject(index).getString("path")
        }
        return result
    }

    private fun readTreeFile(relativePath: String): ByteArray {
        return RustSafBridge.openTreeFileInput(treeUriString, relativePath).use { input ->
            input.readBytes()
        }
    }

    private fun temporaryPaths(): Set<String> {
        return TestTreeDocumentsProvider.relativePaths(appContext)
            .filterTo(linkedSetOf()) { path -> path.substringAfterLast('/').contains(".berrykeep-part-") }
    }

    private fun waitForTreeVersionGreaterThan(previous: Long, timeoutMs: Long = 5_000): Boolean {
        val deadline = SystemClock.elapsedRealtime() + timeoutMs
        while (SystemClock.elapsedRealtime() < deadline) {
            if (RustSafBridge.getTreeChangeVersion(treeUriString) > previous) {
                return true
            }
            SystemClock.sleep(100)
        }
        return false
    }
}
