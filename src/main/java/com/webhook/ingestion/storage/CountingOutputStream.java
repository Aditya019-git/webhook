package com.webhook.ingestion.storage;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/**
 * Tracks exact compressed bytes written to the underlying FileOutputStream without OS stat syscalls.
 */
final class CountingOutputStream extends FilterOutputStream {

    private long bytesWritten;

    CountingOutputStream(OutputStream out) {
        super(out);
    }

    @Override
    public void write(int b) throws IOException {
        out.write(b);
        bytesWritten += 1;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        out.write(b, off, len);
        bytesWritten += len;
    }

    long getBytesWritten() {
        return bytesWritten;
    }
}
