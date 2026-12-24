import { Schema } from "effect";

/** The scope or the question wasn't one this reader answers. */
export class ReadRefused extends Schema.TaggedError<ReadRefused>()("ReadRefused", {
  reason: Schema.Literals(["fields", "refs", "scope", "tenant", "window"]),
}) {}
