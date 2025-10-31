import archiver from "archiver";
import { defineClientEventHandler } from "~/server/internal/clients/event-handler";
import contextManager from "~/server/internal/downloads/coordinator";
import libraryManager from "~/server/internal/library";
import { Readable } from "node:stream";

function webReadableToNode(readable: ReadableStream) {
  const reader = readable.getReader();
  const asyncIterable = (async function* () {
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        // value might be a Uint8Array
        yield Buffer.from(value as any);
      }
    } finally {
      try {
        reader.releaseLock();
      } catch (_) {
        // ignore
      }
    }
  })();

  return Readable.from(asyncIterable);
}

/**
 * Stream a download context as a ZIP to the provided H3 response.
 * This is exported so other endpoints (like the convenience zip endpoint)
 * can reuse the same streaming logic without duplicating code.
 */
export async function streamContextAsZip(h3: any, context: any) {
  // Headers for zip download
  setHeader(h3, "Content-Type", "application/zip");
  setHeader(
    h3,
    "Content-Disposition",
    `attachment; filename="${encodeURIComponent(context.versionName)}.zip"`,
  );

  // Use a low compression level to reduce CPU usage on the server.
  // Level 1 offers much faster compression with larger output size.
  const archive = archiver("zip", { zlib: { level: 1 } });

  // Pipe archive to response
  archive.pipe(h3.node.res);

  // Append files from the manifest. Use the lengths to compute size (not strictly required for archiver)
  for (const filename of Object.keys(context.manifest)) {
    // read full file by summing lengths
    const manifestFile = context.manifest[filename];
    const fullLength = manifestFile.lengths.reduce((a, b) => a + b, 0);

    const fileStream = await libraryManager.readFile(
      context.libraryId,
      context.libraryPath,
      context.versionName,
      filename,
      { start: 0, end: fullLength },
    );

    if (!fileStream) {
      // fail early if a file cannot be read
      archive.destroy();
      throw createError({ statusCode: 500, statusMessage: `Failed to read ${filename}` });
    }

    // libraryManager provides a Web ReadableStream; convert to Node Readable
    const nodeStream = webReadableToNode(fileStream as unknown as ReadableStream);

    archive.append(nodeStream, { name: filename });
  }

  // Finalize archive. When complete, close response.
  await archive.finalize();
}

export default defineClientEventHandler(async (h3) => {
  const query = getQuery(h3);
  const contextId = query.context?.toString();
  if (!contextId)
    throw createError({ statusCode: 400, statusMessage: "Missing context" });

  const context = await contextManager.fetchContext(contextId);
  if (!context)
    throw createError({ statusCode: 400, statusMessage: "Invalid download context." });

  await streamContextAsZip(h3, context);

  return;
});
