import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Ajv2020 } from "ajv/dist/2020.js";
import formats from "ajv-formats";
import { parse } from "yaml";
import type { OutboundMessage } from "../../src/infrastructure/kafka/kafka.js";

type Node = Record<string, unknown>;
type Contract = "openapi" | "asyncapi";
type Example = { headers: Record<string, string>; payload: unknown };

const documents: Record<Contract, Node> = { openapi: load("openapi.yaml"), asyncapi: load("asyncapi.yaml") };
export const { openapi, asyncapi } = documents;

const ajv = new Ajv2020({ allErrors: true, allowUnionTypes: true });
formats.default(ajv);
// Ajv compiles each document as a whole, so their top-level fields have to be known keywords.
ajv.addVocabulary([...new Set(Object.values(documents).flatMap((document) => Object.keys(document)))]);
for (const [id, document] of Object.entries(documents)) ajv.addSchema(document, id);

/** Fails unless the API documents this status for the operation, with the response's headers and body. */
export async function assertDocumentedResponse(operation: string, response: Response): Promise<void> {
  const [method = "", path = ""] = operation.split(" ");
  const responses = `#/paths/${segment(path)}/${method.toLowerCase()}/responses`;
  assert.ok(nodeAt("openapi", responses), `${operation} is not documented`);

  const status = String(response.status);
  const pointer = followRef(
    "openapi",
    `${responses}/${nodeAt("openapi", `${responses}/${status}`) ? status : "default"}`,
  );
  const documented = nodeAt("openapi", pointer);
  assert.ok(documented, `${operation} does not document ${status}`);

  for (const name of Object.keys(childOf(documented, "headers"))) {
    const header = followRef("openapi", `${pointer}/headers/${segment(name)}`);
    const value = response.headers.get(name);
    if (value === null) assert.notEqual(nodeAt("openapi", header)?.required, true, `${status} must send ${name}`);
    else assertValid("openapi", `${header}/schema`, value);
  }

  const body = await response.text();
  if (!documented.content) {
    assert.equal(body, "", `${status} must not have a body`);
    return;
  }
  const mediaType = response.headers.get("content-type")?.split(";")[0] ?? "";
  assert.ok(mediaType in childOf(documented, "content"), `${status} must not be ${mediaType}`);
  assertValid("openapi", `${pointer}/content/${segment(mediaType)}/schema`, JSON.parse(body));
}

/** Fails unless the message has the headers, key and payload documented for its event type. */
export function assertDocumentedMessage(message: Omit<OutboundMessage, "key"> & { key?: string }): void {
  const event = JSON.parse(message.value) as { type?: unknown };
  const pointer = messagePointers().find((candidate) => nodeAt("asyncapi", candidate)?.name === event.type);
  assert.ok(pointer, `${String(event.type)} is not documented`);

  assertValid("asyncapi", `${pointer}/payload`, event);
  assertValid("asyncapi", messagePart(pointer, "headers"), message.headers);
  if (message.key !== undefined) assertValid("asyncapi", messagePart(pointer, "bindings/kafka/key"), message.key);
}

/** The `name` of every message an operation sends or receives, which is the event type. */
export function messageNames(operation: string): string[] {
  return operationMessages(operation).map((pointer) => String(nodeAt("asyncapi", pointer)?.name));
}

/** The documented examples of the messages an operation sends or receives, as they travel on the wire. */
export function examplesOf(operation: string): Omit<OutboundMessage, "key">[] {
  return operationMessages(operation).flatMap((pointer) =>
    ((nodeAt("asyncapi", pointer)?.examples ?? []) as Example[]).map(({ headers, payload }) => ({
      headers,
      value: JSON.stringify(payload),
    })),
  );
}

function assertValid(contract: Contract, pointer: string, value: unknown): void {
  const validate = ajv.getSchema(`${contract}${pointer}`);
  assert.ok(validate, `${contract}${pointer} is not a schema`);
  assert.ok(validate(value), `${contract}${pointer}: ${ajv.errorsText(validate.errors)}`);
}

function messagePointers(): string[] {
  return Object.keys(childOf(asyncapi, "components", "messages")).map((name) => `#/components/messages/${name}`);
}

function operationMessages(operation: string): string[] {
  const messages = (childOf(asyncapi, "operations", operation).messages ?? []) as { $ref: string }[];
  return messages.map(({ $ref }) => followRef("asyncapi", $ref));
}

// A trait supplies whatever the message does not set itself.
function messagePart(pointer: string, part: string): string {
  const traits = (nodeAt("asyncapi", pointer)?.traits ?? []) as { $ref: string }[];
  const owner = [pointer, ...traits.map(({ $ref }) => $ref)].find((candidate) =>
    nodeAt("asyncapi", `${candidate}/${part}`),
  );
  assert.ok(owner, `${pointer} documents no ${part}`);
  return `${owner}/${part}`;
}

function followRef(contract: Contract, pointer: string): string {
  const ref = nodeAt(contract, pointer)?.$ref;
  return typeof ref === "string" ? ref : pointer;
}

function nodeAt(contract: Contract, pointer: string): Node | undefined {
  let node: unknown = documents[contract];
  for (const part of pointer.slice(2).split("/")) {
    const key = decodeURIComponent(part).replaceAll("~1", "/").replaceAll("~0", "~");
    node = typeof node === "object" && node !== null ? (node as Node)[key] : undefined;
  }
  return node as Node | undefined;
}

function childOf(node: Node, ...path: string[]): Node {
  return path.reduce<Node>((parent, key) => (parent[key] ?? {}) as Node, node);
}

/** A JSON Pointer segment in the URI fragment form that `$ref` and Ajv use. */
function segment(key: string): string {
  return encodeURIComponent(key.replaceAll("~", "~0").replaceAll("/", "~1"));
}

function load(file: string): Node {
  return parse(readFileSync(new URL(`../../contracts/${file}`, import.meta.url), "utf8")) as Node;
}
