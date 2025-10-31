import { defineClientEventHandler } from "~/server/internal/clients/event-handler";
import contextManager from "~/server/internal/downloads/coordinator";
import { streamContextAsZip } from "~/server/api/v2/client/download.get";

export default defineClientEventHandler(async (h3) => {
  const query = getQuery(h3);
  const game = query.game?.toString();
  const version = query.version?.toString();

  if (!game || !version)
    throw createError({ statusCode: 400, statusMessage: "Missing game or version" });

  const contextId = await contextManager.createContext(game, version);
  if (!contextId)
    throw createError({ statusCode: 400, statusMessage: "Invalid game or version" });

  const context = await contextManager.fetchContext(contextId);
  if (!context)
    throw createError({ statusCode: 400, statusMessage: "Failed to fetch created context" });

  await streamContextAsZip(h3, context);

  return;
});
