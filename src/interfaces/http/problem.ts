import { STATUS_CODES } from "node:http";
import type { Response } from "express";

/** Where an invalid value was found: a JSON Pointer into the body, or a header. */
export type InvalidField = { detail: string } & ({ pointer: string } | { header: string });

export type ProblemMembers = { detail?: string; errors?: InvalidField[] };

/**
 * Responds with RFC 9457 problem details. Every problem has the type about:blank, so the status code identifies it,
 * `title` is the status text and `detail` explains this occurrence.
 */
export function sendProblem(res: Response, status: number, members: ProblemMembers = {}): void {
  res
    .status(status)
    .type("application/problem+json")
    .json({ type: "about:blank", title: STATUS_CODES[status], status, ...members });
}

/** An RFC 6901 pointer into the request body, in the URI fragment form RFC 9457 uses. */
export function jsonPointer(path: readonly string[]): string {
  const segments = path.map((segment) => encodeURIComponent(segment.replaceAll("~", "~0").replaceAll("/", "~1")));
  return `#${segments.map((segment) => `/${segment}`).join("")}`;
}
