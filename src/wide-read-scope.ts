import { Effect, Option } from "effect";

import { ORIGIN_LABEL } from "./wide-event.js";
import { ReadRefused } from "./wide-read-refused.js";

/**
 * Whose rows a read may see. Only the two functions here make one: the private field means neither
 * the types nor the running code will take a look-alike, such as a parsed request body.
 */
export class ReadScope {
  readonly #tenant: Option.Option<string>;

  private constructor(tenant: Option.Option<string>) {
    this.#tenant = tenant;
  }

  /** One customer. Take `tenant` from the credential you have just checked, never from a parameter. */
  static forTenant(tenant: string): Effect.Effect<ReadScope, ReadRefused> {
    return ORIGIN_LABEL.test(tenant)
      ? Effect.succeed(new ReadScope(Option.some(tenant)))
      : Effect.fail(new ReadRefused({ reason: "tenant" }));
  }

  /** Every customer. Make it only for an operator's own credential. */
  static forOperator(): ReadScope {
    return new ReadScope(Option.none());
  }

  /** The tenant a scope allows, or none for an operator. Refuses anything not made here. */
  static tenantOf(scope: ReadScope): Effect.Effect<Option.Option<string>, ReadRefused> {
    return #tenant in scope
      ? Effect.succeed(scope.#tenant)
      : Effect.fail(new ReadRefused({ reason: "scope" }));
  }
}
