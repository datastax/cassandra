# Custom instructions

## Tool use

- Always prefer the most specific built-in tool over applying the same operation indirectly through `execute_command`.
  - Edit files with `apply_diff`, `insert_content` (line 0 appends to the end of a file), `search_and_replace` or `write_file`:
    never with `printf`, `echo`, heredocs, `sed`, `tee` or redirections (`>`, `>>`).
  - Read files with `read_file`: never with `cat`, `head` or `tail`.
  - Search with `grep`, `glob` and `list_files`: never with shell `grep`, `find` or `ls`.
- Use `execute_command` only for what has no built-in equivalent (builds, tests, `git`, `gh` and other system commands) or when
  the built-in tools are unable to perform the operation (e.g. a built-in tool refuses a path).
