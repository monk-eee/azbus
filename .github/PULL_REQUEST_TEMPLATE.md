## Problem

<!-- Explain the gap and link the source evidence, spec or issue. -->

## Change

<!-- Explain the solution choice, scope, and what remains unverified. -->

## Decisions

- Covering spec section or ADR, or why none is needed:

## Validation

<!-- Record actual commands and outcomes. Explain every non-applicable item. -->

- [ ] Relevant regression/behavior tests fail without the change and pass with it
- [ ] Documentation/ADR audit, source-size audit and affected script tests pass
- [ ] Rust fmt, clippy, tests and dependency policy pass, or no Cargo code exists/is changed
- [ ] Extraction preserves downstream fixtures, data, help, flags, ports and benchmark bounds, or no extraction

## Honesty and safety

- [ ] Proposed work is not described as implemented; evidence matches the claim
- [ ] Platform code contains no product-specific Azure service semantics
- [ ] Docs, links, ADR numbers/index/status and compatibility claims are consistent
- [ ] No secrets, raw credentials, private references or identifying datasets
- [ ] New dependencies and abstractions have a demonstrated need

## Sign-off

- [ ] Every commit has DCO `Signed-off-by` certification
