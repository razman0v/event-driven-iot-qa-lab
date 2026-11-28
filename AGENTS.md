# Standing working agreements

- Check the current Git branch and working tree before making new changes.
- The main branch is `master`. Start each independent task on one working
  branch from the agreed current state. Keep unrelated changes separate.
- Make fixes, documentation edits, and subtasks for the current work on the
  same working branch. Do not create additional branches for them.
- After completing the task and receiving successful user check results for the
  current changes, create the final local commit, integrate the working branch
  into `master`, and delete it with `git branch -d`. These local actions need
  no separate confirmation.
- Prefer `git merge --ff-only`. If a fast-forward is impossible, keep both
  branches and report the reason. Do not force updates or use `-D`.
- Keep the work on the working branch until checks for the current version are
  confirmed. Do not integrate unchecked changes into `master`. Earlier runs
  do not verify subsequent changes to the code.
- Do not switch branches while another contributor is editing the same working
  directory. Preserve any uncommitted changes first.
- The user permits intermediate local commits. Commit only changes relevant
  to the task and exclude secrets and run artifacts.
- Pushing to GitHub and publishing require separate explicit user instructions.
- Do not independently run installation, uv, Docker, tests, linters,
  formatters, builds, device runs, or any other checks of the modified code
  or application.
- For each run, send the user the full command with `cd` into the actual
  working directory, along with its purpose and expected result. Wait for
  the user to run it and provide the output.
- Do not read or use commercial repositories or materials.
