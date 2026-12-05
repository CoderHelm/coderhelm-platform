# xy. `xy_merge_keeps_both_sides_and_parses`

**What happened:** CoderHelm merged the base into a pull request's branch, and one file both sides had changed, a dashboard component, conflicted. The base had changed many of its lines; the branch had added two. CoderHelm sent all three versions of the whole file to the model, cut at a size limit, and committed what came back: a few lines of prose ("I'll analyze the differences between the three versions: ...") and then a different file, with most of the base's changes gone. It failed to compile at its first line, and it was pushed. The right result was the base's file with the branch's two lines.

**Why:** the conflicted merge (`pr::resolve_conflicts`) handed every file both sides changed to the model whole, even where the two sides' changes didn't touch. The reply was checked only for being empty, for losing most of the smaller side, and with a bracket scan compared with the branch's version. A prose lead-in and a rewritten file passed all three.

**The guarantee:** CoderHelm never commits a merge result that adds prose, drops either side's changes, or fails to parse.

- Each file is merged three ways (`merge3::merge_text`). Every change only one side made, or both made the same way, is applied mechanically, with no model.
- Only a hunk both sides changed differently goes to the model, alone with its ancestor, ours and theirs and a few unchanged lines around it. Its reply must be that hunk's lines: prose, markdown fences and conflict markers are stripped where they wrap it and refused inside it, it can't be longer than both sides together, and every identifier either side added must still be there.
- The merged file is checked before anything is committed (`merge3::check_merged`): no conflict markers or prose, a line count within both sides' changes together, both sides' added identifiers present, and it parses for its language as well as the sides do (TypeScript, TSX, JavaScript, Python and Rust by their parsers; JSON, YAML and TOML must parse; other code by the bracket scan).
- A merge that fails is tried once more with smaller hunks. Failing again, nothing is pushed and the branch stays as it was. The failure is CoderHelm's own problem: an internal alert, a line on the run page, and the reason as the stop reason.

The case replays it with invented content: a TSX file where the base changed many lines and the branch added two merges mechanically without asking the model, the result that was pushed fails every check, and a model reply of prose plus a rewritten file for a real overlapping hunk pushes nothing.
