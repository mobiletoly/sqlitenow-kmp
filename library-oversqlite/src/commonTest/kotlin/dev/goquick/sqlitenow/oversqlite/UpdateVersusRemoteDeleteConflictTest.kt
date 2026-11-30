package dev.goquick.sqlitenow.oversqlite

import kotlinx.serialization.json.Json
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs

internal class UpdateVersusRemoteDeleteConflictTest : CrossTargetSyncTestSupport() {

    @Test
    fun invalidKeepDecisionsPreserveOfflineUpdateUntilAppAcceptsDeletion() = runOwnedWebDatabaseTest {
        val server = MockSyncServer()
        val deleterDb = newDb()
        val editorDb = newDb()
        val deleterHttp = server.newHttpClient()
        val editorHttp = server.newHttpClient()
        try {
            createUsersAndPostsTables(deleterDb)
            createUsersAndPostsTables(editorDb)
            val deleter = newClient(deleterDb, deleterHttp)
            var automaticDecision: MergeResult = MergeResult.KeepLocal
            val editor = newClient(editorDb, editorHttp, resolver = Resolver { automaticDecision })
            deleter.openAndConnect("user-1").getOrThrow()
            editor.openAndConnect("user-1").getOrThrow()

            insertUser(deleterDb, "u1", "Original")
            deleter.sync().getOrThrow()
            editor.sync().getOrThrow()
            assertEquals("Original", scalarText(editorDb, "SELECT name FROM users WHERE id = 'u1'"))

            deleterDb.execSQL("DELETE FROM users WHERE id = 'u1'")
            deleter.sync().getOrThrow()

            updateUserName(editorDb, "u1", "Edited offline")
            val checkpoint = scalarLong(editorDb, "SELECT last_bundle_seq_seen FROM _sync_attachment_state")
            val autoError = assertIs<InvalidConflictResolutionException>(editor.pushPending().exceptionOrNull())
            assertEquals(MergeResult.KeepLocal, autoError.result)
            assertEquals("UPDATE", scalarText(editorDb, "SELECT op FROM _sync_dirty_rows WHERE table_name = 'users'"))
            assertEquals(0L, scalarLong(editorDb, "SELECT count(*) FROM _sync_outbox_rows"))

            automaticDecision = MergeResult.DeferConflict
            val pending = assertIs<ConflictNeedsResolutionException>(editor.pushPending().exceptionOrNull()).pending
            val merged = Json.parseToJsonElement("""{"id":"u1","name":"Merged"}""")
            for (choice in listOf(MergeResult.KeepLocal, MergeResult.KeepMerged(merged))) {
                val error = assertIs<InvalidConflictResolutionException>(editor.resolveConflict(pending, choice).exceptionOrNull())
                assertEquals(choice, error.result)
                assertEquals(pending, editor.pendingConflict().getOrThrow())
                assertEquals(pending.canonicalRequestHash, scalarText(editorDb, "SELECT canonical_request_hash FROM _sync_outbox_bundle"))
                assertEquals(checkpoint, scalarLong(editorDb, "SELECT last_bundle_seq_seen FROM _sync_attachment_state"))
                assertEquals("Edited offline", scalarText(editorDb, "SELECT name FROM users WHERE id = 'u1'"))
            }
            editor.resolveConflict(pending, MergeResult.AcceptServer).getOrThrow()
            editor.sync().getOrThrow()
            deleter.pullToStable().getOrThrow()
            assertEquals(null, editor.pendingConflict().getOrThrow())
            assertEquals(0L, scalarLong(editorDb, "SELECT count(*) FROM _sync_dirty_rows"))
            assertEquals(0L, scalarLong(editorDb, "SELECT count(*) FROM users WHERE id = 'u1'"))
            assertEquals(0L, scalarLong(deleterDb, "SELECT count(*) FROM users WHERE id = 'u1'"))
        } finally {
            deleterHttp.close()
            editorHttp.close()
            deleterDb.close()
            editorDb.close()
        }
    }
}
