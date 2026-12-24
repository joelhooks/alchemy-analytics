import { Schema } from "effect";

/** The read was stopped. Its message says nothing about whose rows or how many. */
export class ReadFailed extends Schema.TaggedError<ReadFailed>()("ReadFailed", {
  reason: Schema.Literals(["another-tenant", "malformed", "unavailable"]),
}) {}
