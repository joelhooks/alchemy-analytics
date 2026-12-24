import { Schema } from "effect";

/** The table gave no usable answer. `status` is 0 when it gave none at all. */
export class TableUnavailable extends Schema.TaggedError<TableUnavailable>()("TableUnavailable", {
  status: Schema.Int,
}) {}
