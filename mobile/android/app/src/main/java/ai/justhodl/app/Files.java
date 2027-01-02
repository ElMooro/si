package ai.justhodl.app;

import android.content.ContentProvider;
import android.content.ContentValues;
import android.content.Context;
import android.database.Cursor;
import android.database.MatrixCursor;
import android.net.Uri;
import android.os.ParcelFileDescriptor;
import android.provider.OpenableColumns;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/** Hands one picture to the app the owner picked in the share sheet. Only files put in the "share" folder can be opened. */
public final class Files extends ContentProvider {
    static File folder(Context c) throws IOException {
        File d = new File(c.getCacheDir(), "share");
        if (!d.isDirectory() && !d.mkdirs()) throw new IOException("no folder");
        return d;
    }

    static Uri put(Context c, String name, byte[] data) throws IOException {
        File d = folder(c);
        File[] old = d.listFiles();
        if (old != null) for (File f : old) if (System.currentTimeMillis() - f.lastModified() > 86400000L && !f.delete()) break;
        String n = name.replaceAll("[^A-Za-z0-9._-]", "-");
        try (OutputStream o = new FileOutputStream(new File(d, n))) { o.write(data); }
        return new Uri.Builder().scheme("content").authority("ai.justhodl.app.files").appendPath(n).build();
    }

    private File file(Uri u) throws FileNotFoundException {
        String n = u.getLastPathSegment();
        if (n == null || getContext() == null || !n.matches("[A-Za-z0-9_-][A-Za-z0-9._-]*")) throw new FileNotFoundException();
        return new File(new File(getContext().getCacheDir(), "share"), n);
    }

    @Override public boolean onCreate() { return true; }
    @Override public String getType(Uri u) { return "image/png"; }
    @Override public ParcelFileDescriptor openFile(Uri u, String mode) throws FileNotFoundException { return ParcelFileDescriptor.open(file(u), ParcelFileDescriptor.MODE_READ_ONLY); }

    @Override public Cursor query(Uri u, String[] what, String where, String[] args, String order) {
        MatrixCursor c = new MatrixCursor(new String[]{OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE});
        try { File f = file(u); c.addRow(new Object[]{f.getName(), f.length()}); } catch (FileNotFoundException e) { return c; }
        return c;
    }

    @Override public Uri insert(Uri u, ContentValues v) { return null; }
    @Override public int delete(Uri u, String w, String[] a) { return 0; }
    @Override public int update(Uri u, ContentValues v, String w, String[] a) { return 0; }
}
