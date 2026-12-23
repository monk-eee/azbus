# ADR-0011: Store large message bodies apart

- **Status:** Accepted

## Context

Azure Service Bus Premium allows messages of up to 100 MB. Azbus stopped at the
256 KB of Standard. With only that number raised, one 100 MB message:

- needed about 600 MB of memory to send and again to receive, because it was
  copied at every step: the assembled frames, the decoded value, the message,
  the store's own message, SQLite's copy of the parameter and SQLite's record;
- held up everyone else's sends for about 1.3 seconds with a store on disk, each
  time it was stored, locked and released. SQLite runs one write at a time, and
  it rewrites the whole row, body included, to change a lock;
- held up every other delivery on its AMQP session until it was sent.

## Decision and scope

- **One server-wide limit** for AMQP messages and batches:
  `--max-message-size-kb` or `AZBUS_MAX_MESSAGE_SIZE_KB`, 256 by default and at
  most 102400. Every link announces it.
- **A body above 256 KB goes into its own table**, `large_bodies`, in parts of
  1 MB. Each part is its own short transaction. The message row is written last
  and refers to the body, so nobody sees half a message. Smaller bodies stay
  where they were.
- **Messages can share a body.** Copies for several subscriptions refer to the
  same one. A trigger deletes it with the last message that uses it. Parts of an
  interrupted send are deleted when the store is next opened.
- **Triggers keep the size of each queue and subscription.** Every send checks it, and
  used to add up all messages.
- **A body is moved from step to step, not copied**, and read back in parts
  after the message is locked. In receive-and-delete mode, a large message is
  deleted only after its body was read.
- **Links take turns.** Azbus sends up to 32 frames of one link, then goes on to
  the next, and looks for incoming frames in between.
- **A connection stores one large message in the background.** Later messages on
  the same link, and the end of the link, wait for it. Other links don't.

## Alternatives and consequences

- **Raise only the number:** rejected for the reasons above.
- **Store parts as the frames arrive**, so that a message never has to fit in
  memory: rejected for now. It would need about 1 MB instead of the size of the
  message, but the header, properties and body would have to be decoded piece by
  piece. The table allows it later.
- **A limit for each queue**, like `MaxMessageSizeInKilobytes` in Azure: not now.
  One setting is enough to test larger messages.
- A message still needs about its own size in memory while it is sent or
  received, and once more with an in-memory store. The number of senders isn't
  limited, so a high limit lets clients use a lot of memory.
- The store's schema goes from version 6 to 7. An older Azbus can't open a store
  after a newer one has used it.
- One client's messages on the same connection can still wait for each other in
  its SDK. Azbus can't change that.

## Verification criteria

- One 100 MB message needs at most 1.5 times its size in extra memory with a
  store on disk, and 2.5 times with one in memory.
- While a 100 MB message is stored, locked or released on disk, the slowest
  small send on another connection takes at most 100 ms longer than with nothing
  large going on. It took over a second before.
- A small delivery arrives before half of a large one on another link was sent.
- Messages of one link keep their order, also after a large one.
- Large bodies survive a restart, are shared between subscriptions, and are gone
  once nothing uses them.
- Small messages are at least as fast as before, within 5%.
- A send takes the same time with 100 and with 30,000 messages waiting.

## Rollout and rollback

The limit stays at 256 KB unless it is set. To go back to an older version, use a
copy of the store made before the update, or start with an empty one.
