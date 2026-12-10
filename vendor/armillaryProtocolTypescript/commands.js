/** Parse a session skill alias and its optional argument string. */
export function ParseSkillCommand(input) {
  const match = /^\/([a-zA-Z][a-zA-Z0-9_-]{0,63})(?: ([\s\S]*))?$/u.exec(input.trim());
  if (match) return { skill: match[1], args: match[2] ?? '' };
}
