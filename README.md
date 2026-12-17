# pi-bgjob

Background shell jobs for the pi coding agent. The model can start a
long-running command, keep working, and check on it later instead of blocking
its turn on the built-in `bash` tool.

## Install

From a clone of this repo:

```bash
ln -s "$PWD/bgjob.ts" ~/.pi/agent/extensions/bgjob.ts
```

Then run `/reload` in pi. To try it without installing: `pi -e ./bgjob.ts`.

## Tools

These are tools for the model, not slash commands. Ask pi to run something in
the background and it will use them.

- `bg_start(command, label?, timeout_s?)`: start a command and return a job id
  (`j1`, `j2`, ...) right away
- `bg_check(job_id?, wait_s?)`: show a job's state and new output, or list all
  jobs. `wait_s` (0-300) waits for a change before returning
- `bg_kill(job_id)`: stop a job and its child processes

The status bar shows how many jobs are running and done.

## Limits

- Jobs are killed after 30 minutes unless `timeout_s` says otherwise.
- Each job keeps the first and last 32KB of its output, and a check shows at
  most 8KB. Anything cut is marked `… [N bytes elided] …`.
- stderr is only shown when a job fails. Add `2>&1` to the command to see it
  in the normal output.
- Finished jobs are dropped after 30 minutes.
- Jobs do not survive `/reload` or a pi restart: running ones are killed.

## License

MIT
