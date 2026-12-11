/** Parse a session skill alias and its optional argument string. */
export function ParseSkillCommand(input) {
  const match = /^\/([a-zA-Z][a-zA-Z0-9_-]{0,63})(?: ([\s\S]*))?$/u.exec(input.trim());
  if (match) return { Skill: match[1], Args: match[2] ?? '' };
}
