import { Cause, Option, Predicate } from "effect";

const NAME = /^[A-Za-z][A-Za-z0-9]{0,63}$/u;

const MAX_DEPTH = 5;

/** An HTTP status, or 0 for no answer. It tells a wrong secret from an outage. */
const statusOf = (failure: unknown) =>
  Predicate.hasProperty(failure, "status") &&
  Number.isInteger(failure.status) &&
  Number(failure.status) >= 0 &&
  Number(failure.status) <= 599
    ? ` ${String(failure.status)}`
    : "";

/** Only a real error's `name` is read. On any other object it could be a person's. */
const nameOf = (failure: unknown) => {
  const names = [
    Predicate.hasProperty(failure, "_tag") ? failure._tag : undefined,
    failure instanceof Error ? failure.name : undefined,
  ];

  const name = names.find((one): one is string => Predicate.isString(one) && NAME.test(one));

  return `${name ?? "unnamed"}${statusOf(failure)}`;
};

/** The next failure down: an Effect error's `reason`, or whatever caused this one. */
const under = (failure: unknown) =>
  ["reason", "cause"]
    .map((key) => (Predicate.hasProperty(failure, key) ? failure[key] : undefined))
    .find((next) => Predicate.isObject(next));

/**
 * Says what failed by the names of its errors, outermost first, such as `EventSinkError < TypeError`.
 * A message can quote the event that was refused, so messages never reach a log.
 */
export const describeFailure = (cause: Cause.Cause<unknown>) => {
  if (Cause.hasInterruptsOnly(cause)) {
    return "interrupted";
  }

  const names: string[] = [];
  let failure = Option.getOrElse(Cause.findErrorOption(cause), () => Cause.squash(cause));

  while (failure !== undefined && names.length < MAX_DEPTH) {
    names.push(nameOf(failure));
    failure = under(failure);
  }

  return names.join(" < ");
};
