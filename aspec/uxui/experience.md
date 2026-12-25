# Experience

botcore has no accounts, sign-up, billing or notifications. Its users are developers and operators. End users belong to the apps built on it.

## Signup and account

Account management:
- Operators issue and revoke service tokens with the CLI.

Invitations and team/group management:
- Apps define their own tiers, such as account, team and owner. botcore only requires that the first tier is the tenant.

RBAC/permissions:
- The app's backend turns its login into a grant. See [`architecture/security.md`](../architecture/security.md).

## Regular usage

Agent developer:
- Writes or configures a runtime, starts a runner with a URL and a token, and it receives turns. No inbound port, database access or deployment to botcore is needed.

Application developer:
- Creates a thread, submits input with a key, and iterates over events. Saving the last cursor is enough to resume after a restart.
- The code reads the same in every SDK language.

End user, through an app:
- Sees text as it is written. A page reload or lost connection carries on where it stopped.
- If a model call had to be repeated, the earlier text is replaced by the new answer.
- Can send more input during a turn, and the app chooses whether it waits, steers or interrupts (planned).
- Can take a day to answer an approval without anything timing out, where the runtime can park.
