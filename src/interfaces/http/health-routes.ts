import { Router } from "express";
import type { Logger } from "pino";

/** Mounted ahead of request logging so frequent probes do not flood the logs. */
export function healthRoutes(readiness: () => Promise<void>, logger: Logger): Router {
  const router = Router();

  router.get("/health/live", (_req, res) => {
    res.json({ status: "ok" });
  });

  router.get("/health/ready", async (_req, res) => {
    try {
      await readiness();
      res.json({ status: "ok" });
    } catch (error) {
      logger.warn({ err: error }, "readiness check failed");
      res.status(503).json({ status: "unavailable" });
    }
  });

  return router;
}
