/**
 * Reads across every customer. This has its own entry point so that a lint rule or a search can prove
 * no customer-facing code reaches it. Use it only behind an operator's own credential.
 */
export { operatorScope } from "./wide-read-scope.js";
