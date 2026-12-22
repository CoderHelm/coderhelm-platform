# zq. `zq_tests_run_where_the_unit_tests_do`

**What happened:** An app's repository had a reusable workflow for tests on real phones beside its unit test and type check workflows. CoderHelm took its test environment from the phone workflow, which named a `test/` folder in a zip command and installed one Python tool. A Node repository was set up as Python: after a cache restore the environment counted as complete, `npm ci` was skipped, and no test could run.

**The guarantee:** The environment is the one of the job that runs the unit tests on a pull request, with the steps of the repository's own composite actions. The language is the one its tests run in. A Node restore always installs, and an install that left no packages is reported as a failed install, never as a result of the tests.
