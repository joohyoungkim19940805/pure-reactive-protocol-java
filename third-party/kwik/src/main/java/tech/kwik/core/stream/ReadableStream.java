/*
 * Copyright 2026 PRP contributors.
 * Added 2026-12-17 for the PRP build of Kwik.
 * SPDX-License-Identifier: LGPL-3.0-or-later
 */
package tech.kwik.core.stream;

import java.io.IOException;
import java.util.concurrent.Executor;

/** One consumer, one-shot readiness. Never mix this API with a blocking reader. */
public interface ReadableStream {
    void whenReadable(Executor executor, Runnable continuation);
    /** Return zero for no data, or -1 when the peer has finished. */
    int poll(byte[] buffer) throws IOException;
}
