# xp. `xp_answers_read_the_other_repo`

**What happened:** A person asked on an API repository's pull request why a card read "Ages 1 - 4 years" when the data said 3 months to 4 years. CoderHelm's reply named the website's age formatter as the cause and said it couldn't open that formatter from this repository, so it hadn't confirmed the rounding. The website was another repository of the same team, and CoderHelm's GitHub app could read it.

**Why:** The round that answered had only the tools of the repository it worked in. Nothing told the model the installation's other repositories were readable, and nothing checked an answer that said it couldn't see something it never tried to read.

**The guarantee (invariants, enforced in code):**

- Every worker model loop that is offered tools (the coder, every fix round, the reviewer, ticket replies, triage, skills) is also offered `list_repos`, `read_repo_file` and `search_repo`, read only, over every repository of the team's GitHub installation. They are added in the one place every worker loop starts, and a source scan fails on a worker loop that goes around it. Chat and team agents read the same repositories through their code tools.
- Every such system prompt says the team's whole installation is readable, and to look before answering.
- Text a person reads in which CoderHelm says, in the first person, that it can't see, open, access, read or confirm something is rejected before it is posted, unless a tool call in that same turn returned a refusal; then the line must name the repository or path and the refusal. Sentences about the code or the product are never read as such a claim. A loop's answer that fails is sent back once to look with the tools; a retry that fails or runs out of time never replaces the answer, and what still fails is taken out of the prose only. Code, data and structured output are never edited. The person-text check and the reply composer hold the same rule.
- A source scan fails on any prompt that tells the model it is limited to one repository.

**Where it's enforced:** `common::repo_reach::{defs, call, prompt_for, claim, allowed, strip, look_first, refusal_in}`, `common::repo_read::GitHubHost::installation_repos`, `common::rendered::person_text`, `common::reply_compose::finish`, the worker's `agent::reach::{offer, prompt, Exec, access, kept_answer}` in `agent::provider::converse_as`, Chat's `brain::system_prompt` and `chat_agent::run`, and `tool_registry::BUILTIN`.
