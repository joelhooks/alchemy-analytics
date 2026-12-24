import { Cause, Option, Predicate } from "effect";

const NAME = /^[A-Za-z][A-Za-z0-9]{0,63}$/u;

const MAX_DEPTH = 5;

const nameOf = (failure: unknown) => {
  for (const key of ["_tag", "name"]) {
    const name = Predicate.hasProperty(failure, key) ? failure[key] : undefined;

    if (Predicate.isString(name) && NAME.test(name)) {
      return name;
    }
  }

  return "unnamed";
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
