package io.berrykeep.android

import android.content.Intent
import org.junit.Assert.assertEquals
import org.junit.Test

class FolderPickerGrantFlagsTest {
    @Test
    fun missingAccessFlagsFallBackToReadAndWrite() {
        val both = Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
        assertEquals(both, folderPickerGrantFlags(0))
        assertEquals(both, folderPickerGrantFlags(Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION))
    }

    @Test
    fun explicitAccessFlagsArePreserved() {
        assertEquals(Intent.FLAG_GRANT_READ_URI_PERMISSION,
            folderPickerGrantFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_PREFIX_URI_PERMISSION))
        assertEquals(Intent.FLAG_GRANT_WRITE_URI_PERMISSION,
            folderPickerGrantFlags(Intent.FLAG_GRANT_WRITE_URI_PERMISSION))
    }
}
