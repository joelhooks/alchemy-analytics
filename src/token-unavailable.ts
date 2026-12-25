import { Schema } from "effect";

/** What `wideSender`'s `token` fails with when the app can't get one. Its cause is never logged. */
export class TokenUnavailable extends Schema.TaggedError<TokenUnavailable>()("TokenUnavailable", {
  cause: Schema.Defect(),
}) {}
