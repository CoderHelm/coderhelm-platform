# za. `za_course_order_from_the_code`

**What happened:** Sprint order lived in people's heads. A column's migration and the list that reads it went out in the wrong order, and a page that calls a new endpoint was built before the endpoint merged. Nothing read what each ticket's plan and pull request actually add and use.

**The guarantee:** Navigator reads each item's plan and pull request for what it adds, uses and removes (by patterns on a diff, and by a model on a plan whose answer is checked against the plan's own words), then derives the order with fixed rules. An endpoint one item adds and another calls gives `start_after`; a column a migration adds and another reads gives `deploy_after`; items with nothing in common give `parallel_with`; two items changing one file give a conflict and never `parallel_with`. A ticket with no plan gets no edge and no claim, and a fact the plan does not say is dropped. Every rule names the repository, the file and the thing it rests on.
