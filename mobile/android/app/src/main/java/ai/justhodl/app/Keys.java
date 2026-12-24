package ai.justhodl.app;

import android.content.Context;
import android.content.SharedPreferences;
import android.security.keystore.KeyGenParameterSpec;
import android.security.keystore.KeyProperties;
import android.util.Base64;
import android.util.Log;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.SecureRandom;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

/**
 * Small secrets, locked with a key that never leaves the phone's own key store: the renewal key of the sign-in, the feed's
 * session, the site's sign-in cookie, and this phone's own app key. That last one is made here on the first start, so the
 * installed file holds nothing that opens anything.
 */
final class Keys {
    private static final String LOCK = "jh-lock";
    private static SharedPreferences box;

    private Keys() { }

    static void start(Context c) { box = c.getSharedPreferences("keys", Context.MODE_PRIVATE); }

    private static SecretKey lock() throws Exception {
        KeyStore s = KeyStore.getInstance("AndroidKeyStore");
        s.load(null);
        SecretKey k = (SecretKey) s.getKey(LOCK, null);
        if (k != null) return k;
        KeyGenerator g = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore");
        g.init(new KeyGenParameterSpec.Builder(LOCK, KeyProperties.PURPOSE_ENCRYPT | KeyProperties.PURPOSE_DECRYPT).setBlockModes(KeyProperties.BLOCK_MODE_GCM).setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE).setKeySize(256).build());
        return g.generateKey();
    }

    static synchronized String get(String name) {
        String v = box.getString(name, null);
        if (v == null) return "";
        try {
            byte[] raw = Base64.decode(v, Base64.NO_WRAP);
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(Cipher.DECRYPT_MODE, lock(), new GCMParameterSpec(128, raw, 0, 12));
            return new String(c.doFinal(raw, 12, raw.length - 12), StandardCharsets.UTF_8);
        } catch (Exception e) {          // an unreadable key only means signing in again
            Log.w("JustHodl", "a kept key was not readable: " + e.getClass().getSimpleName());
            box.edit().remove(name).apply();
            return "";
        }
    }

    static synchronized void set(String name, String value) throws Exception {
        if (value == null || value.isEmpty()) { box.edit().remove(name).apply(); return; }
        Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
        c.init(Cipher.ENCRYPT_MODE, lock());
        byte[] iv = c.getIV(), body = c.doFinal(value.getBytes(StandardCharsets.UTF_8)), out = new byte[iv.length + body.length];
        System.arraycopy(iv, 0, out, 0, iv.length);
        System.arraycopy(body, 0, out, iv.length, body.length);
        box.edit().putString(name, Base64.encodeToString(out, Base64.NO_WRAP)).apply();
    }

    /** This phone's own key: 32 random bytes, said with every read of justhodl.ai (the site opens only to the apps). */
    static synchronized String app() {
        String k = get("app");
        if (k.matches("[A-Za-z0-9_-]{43}")) return k;
        byte[] b = new byte[32];
        new SecureRandom().nextBytes(b);
        k = Base64.encodeToString(b, Base64.URL_SAFE | Base64.NO_WRAP | Base64.NO_PADDING);
        try { set("app", k); } catch (Exception e) { Log.w("JustHodl", "the app key was not kept: " + e.getClass().getSimpleName()); }
        return k;
    }
}
