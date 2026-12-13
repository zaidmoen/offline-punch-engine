package com.example.punchsync.android

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import com.example.punchsync.StoredTokens
import com.example.punchsync.TokenStore
import org.json.JSONObject
import java.io.File
import java.security.KeyStore
import java.time.Instant
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

/**
 * Tokens encrypted with a non-exportable AES-256-GCM key held in the Android Keystore (TEE or StrongBox
 * where available). EncryptedSharedPreferences is deprecated (androidx.security:security-crypto 1.1.0), so
 * the platform Keystore is used directly. The file is in no-backup storage: tokens never move to another device.
 */
class KeystoreTokenStore(context: Context) : TokenStore {
    private val file = File(context.noBackupFilesDir, "punch_tokens.bin")
    private val alias = "punch_token_key"

    private fun key(): SecretKey {
        val ks = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
        (ks.getEntry(alias, null) as? KeyStore.SecretKeyEntry)?.let { return it.secretKey }
        val spec = KeyGenParameterSpec.Builder(alias, KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT)
            .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
            .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
            .setKeySize(256)
            .build()
        return KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore")
            .apply { init(spec) }.generateKey()
    }

    @Synchronized
    override fun load(): StoredTokens? {
        if (!file.exists()) return null
        val bytes = file.readBytes()
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, key(), GCMParameterSpec(128, bytes, 0, 12))
        val json = JSONObject(String(cipher.doFinal(bytes, 12, bytes.size - 12)))
        return StoredTokens(json.getString("a"), json.getString("r"), Instant.parse(json.getString("e")))
    }

    @Synchronized
    override fun save(tokens: StoredTokens) {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding").apply { init(Cipher.ENCRYPT_MODE, key()) }
        val plain = JSONObject().put("a", tokens.accessToken).put("r", tokens.refreshToken)
            .put("e", tokens.accessExpiresAt.toString()).toString().toByteArray()
        val tmp = File(file.path + ".tmp")
        tmp.writeBytes(cipher.iv + cipher.doFinal(plain)) // 12-byte GCM IV prefix
        check(tmp.renameTo(file)) { "atomic token write failed" }
    }

    @Synchronized
    override fun clear() {
        file.delete()
    }
}
