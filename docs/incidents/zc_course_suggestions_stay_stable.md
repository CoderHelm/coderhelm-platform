# zc. `zc_course_suggestions_stay_stable`

**What happened:** A suggestion list that reshuffles on every visit, returns after it was dismissed, or offers a person someone else's ticket is noise people learn to ignore.

**The guarantee:** A suggestion's id is the same for the same facts and changes only when a fact it rests on changes; time passing alone changes nothing. "Not now" hides it until its fingerprint changes. Every suggestion has evidence and one typed action whose payload is checked before anything runs; no suggestion offers a Jira action on a ticket that is another person's, and accepting is checked again from the facts. The reviewer asked is who has recent history on the files and the fewest reviews waiting, and with no such person nobody is named.
