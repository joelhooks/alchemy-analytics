import { Schema } from "effect";

/** The app couldn't get its token, so nothing was posted. Why is left out: it could quote the token. */
export class NoToken extends Schema.TaggedError<NoToken>()("NoToken", {}) {}
