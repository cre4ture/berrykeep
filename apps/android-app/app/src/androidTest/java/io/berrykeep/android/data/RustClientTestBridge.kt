package io.berrykeep.android.data

object RustClientTestBridge {
    init {
        System.loadLibrary("android_app")
    }

    @JvmStatic
    external fun scanSafTreeAfterJavaException(treeUri: String): String

    @JvmStatic
    external fun fingerprintSafInputStream(input: java.io.InputStream, sizeBytes: Long): String

    @JvmStatic
    external fun readSafInputStream(input: java.io.InputStream)

    @JvmStatic
    external fun exerciseSafOutputStream(output: java.io.OutputStream, operation: String)

    @JvmStatic
    external fun getAndroidSystemDnsServerCount(): Int

    @JvmStatic
    external fun startRendezvousRenewalScenario(): String

    @JvmStatic
    external fun startFolderSyncOutageScenario(): String

    @JvmStatic
    external fun setFolderSyncOutageScenarioAvailable(available: Boolean)

    @JvmStatic
    external fun getFolderSyncOutageDirectConnectionAttemptCount(): Int

    @JvmStatic
    external fun getFolderSyncOutageRendezvousContactAttemptCount(): Int

    @JvmStatic
    external fun getCapturedRequestPaths(): String

    @JvmStatic
    external fun getPairedSessionCount(): Int

    @JvmStatic
    external fun stopRendezvousRenewalScenario()
}
