# zd. `zd_course_facts_cached_per_head`

**What happened:** Reading every plan and diff of a sprint on every refresh would spend a model call and a GitHub request per item, many times a day, for answers that had not changed.

**The guarantee:** A plan's facts are read again only when its text changes, a pull request's only when its head commit changes (or the fact schema does). An unchanged head runs no reader, and the worker compares the head before it asks GitHub for the patches. A failed read leaves the earlier facts as they were. A team's facts live in its own partition, and a row that is not the asking team's is never read.
