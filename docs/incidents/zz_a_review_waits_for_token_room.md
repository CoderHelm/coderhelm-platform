# zz. `zz_a_review_waits_for_token_room`

**What happened:** A team's monthly token limit was used up while a push waited for its review. The refused model call was read as a failure of the review and sent again two minutes later. That retry landed inside the pull request's ten minute window, so it folded into the review queued for the window's end, and the folded job started its count of tries again. The same refusal came back every ten minutes for hours, and the review never reached its last try or said what it was waiting for.

**The guarantee:** A review the team's limit refuses waits for room. It spends no try and is not counted as a failed review; its check says it waits for the token limit and until when. The stuck-review sweep sends it, for the newest commit, once the limit has room: the month turned, the day turned, or an admin raised the limit. Nothing is sent before that. A person who asked for the review is told once when it runs, and a person who asked a question is told to ask again then. A review that fails for any other reason keeps its count of tries when it folds, so it always ends.

**Where it's enforced:** `worker::passes::review_pr` (`room_wait`, `review_waits_for_room`), `review_sweep` (`note_waiting`, `waits_for_room`, `again`), and `review_gate::collapsed_message`.
