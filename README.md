A mostly vibe-coded relational database engine kernel entirely from scratch using only the Go standard library. NOT FOR PRODUCTION USE as there is not testing, and it hasn't been properly reviewed by human Go experts. It handles page swaps on disk for large workloads, ensures thread safety with a Two-Phase LockManager, guards against power loss via an append-only WAL with ARIES recovery, structures records via slotted pages, indexes keys with a B+ Tree, and interprets strings via a recursive parser.

Atomicity ("A"): The ExecuteUpdate method captures a complete "Before Image" and "After Image." If an operation fails mid-flight, or a user triggers an explicit Abort(), pages can be reverted to their pre-transaction states.

Consistency ("C"): Table modifications are executed within the Slotted-Page Layout. Row fragmentation and memory overlap are mathematically impossible because data allocations bounds are computed using fixed header indices.

Isolation ("I"): The LockManager forces concurrent queries to wait in line. Because ExecuteUpdate keeps exclusive locks until the terminal Commit phase runs (Strict 2PL), intermediate dirty states are invisible to other transactions, preventing dirty reads.

Durability ("D"): The system enforces the "No-Force, Steal" optimization policy. The actual data file updates are lazily managed by the BufferPoolManager to save physical disk wear. However, Commit() triggers an explicit logManager.Flush(). Once that finishes, changes are permanently safe on hardware, even if a power failure occurs.
