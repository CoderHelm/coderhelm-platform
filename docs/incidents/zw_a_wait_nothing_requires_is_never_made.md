# zw. `zw_a_wait_nothing_requires_is_never_made`

**What happened:** A change with nothing a person sees finished with its checks green and the review approving, and its pull request stayed a draft. It waited for an end-to-end proof that nothing required and nothing made, and nothing was set to end the wait. The run page said "completed" and nobody was asked anything. The same hold was found on an earlier run that had since merged.

**The guarantee:** A wait is made one way (`common::wait_model::hold`), which needs the fact that makes it required; a wait whose fact is false is refused. The two-way proof is owed only when the change requires an end-to-end test. Every kind of hold carries what wakes it, a deadline and what happens at the deadline, and a test fails the build if any code makes a draft hold another way.
