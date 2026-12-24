import { Effect, Option, Predicate } from "effect";

import { ORIGIN_LABEL } from "./wide-event.js";
import { ReadRefused } from "./wide-read-refused.js";

let everyone: () => ReadScope;

/**
 * Whose rows a read may see. Only `forTenant` and the operator's own
 * entry point make one: the private field means neither
 * the types nor the running code will take a look-alike, such as a parsed request body.
 */
export class ReadScope {
  readonly #tenant: Option.Option<string>;

  private constructor(tenant: Option.Option<string>) {
    this.#tenant = tenant;
  }

  /** One customer. Take `tenant` from the credential you have just checked, never from a parameter. */
  static forTenant(tenant: string): Effect.Effect<ReadScope, ReadRefused> {
    // Untyped callers can pass undefined, which a pattern would read as the word.
    return Predicate.isString(tenant) && ORIGIN_LABEL.test(tenant)
      ? Effect.succeed(new ReadScope(Option.some(tenant)))
      : Effect.fail(new ReadRefused({ reason: "tenant" }));
  }

  static {
    everyone = () => new ReadScope(Option.none());
  }

  /** The tenant a scope allows, or none for an operator. Refuses anything not made here. */
  static tenantOf(scope: ReadScope): Effect.Effect<Option.Option<string>, ReadRefused> {
    return #tenant in scope
      ? Effect.succeed(scope.#tenant)
      : Effect.fail(new ReadRefused({ reason: "scope" }));
  }
}

/** Exported to apps only through `wide-operator`, so a search can prove a customer's route never uses it. */
export const operatorScope = () => everyone();
