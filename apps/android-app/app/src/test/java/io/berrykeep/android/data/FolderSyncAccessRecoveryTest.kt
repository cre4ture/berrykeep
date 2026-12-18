package io.berrykeep.android.data

import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test

class FolderSyncAccessRecoveryTest {
    private val profile = FolderSyncConfig(
        id = "camera", label = "Fotos", prefix = "devices/photos",
        localFolder = "/storage/emulated/0/DCIM/Camera",
        localFolderTreeUri = "content://com.android.externalstorage.documents/tree/primary%3ADCIM%2FCamera",
    )

    @Test
    fun regrantPreservesProfileIdentityAndSyncState() {
        assertEquals(
            profile,
            profile.withRestoredFolderAccess("/storage/emulated/0/DCIM/Camera/", profile.localFolderTreeUri!!),
        )
        val paused = profile.copy(enabled = false)
        assertEquals(paused, paused.withRestoredFolderAccess(profile.localFolder, profile.localFolderTreeUri!!))
    }

    @Test
    fun equivalentPathsCannotChangeTheTreeUriThatKeysNativeSyncHistory() {
        val aliases = listOf(
            "content://com.android.externalstorage.documents/tree/raw%3A%2Fstorage%2Femulated%2F0%2FDCIM%2FCamera",
            "content://other.provider/tree/primary%3ADCIM%2FCamera",
        )
        aliases.forEach { alias ->
            assertThrows(IllegalArgumentException::class.java) {
                profile.withRestoredFolderAccess(profile.localFolder, alias)
            }
        }
    }

    @Test
    fun selectingDifferentFolderCannotRetargetExistingSyncProfile() {
        assertThrows(IllegalArgumentException::class.java) {
            profile.withRestoredFolderAccess("/storage/emulated/0/DCIM", "different-uri")
        }
    }
}
