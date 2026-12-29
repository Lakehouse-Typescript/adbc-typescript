import { invalid, unsupported } from '../errors.js'

// Skip strings, quoted identifiers and comments before counting positional SQLite slots.
const tokens =
  /--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:''|[^'])*'|"(?:""|[^"])*"|\x60(?:\x60\x60|[^\x60])*\x60|\[[^\]]*\]|\?\d*|[:@$][\w$\u0080-\uffff]+|[a-zA-Z_\u0080-\uffff][\w$\u0080-\uffff]*|[()]|[^\s;]/gu
export function analyze(sql: string) {
  if (sql.includes('\0')) invalid('Embedded NUL in SQL')
  let count = 0
  let verb = ''
  let depth = 0
  for (const match of sql.matchAll(tokens)) {
    const token = match[0]
    if (token.startsWith('--') || token.startsWith('/*')) continue
    if (token === '(') depth++
    if (token === ')') depth--
    if (token.startsWith('?')) {
      count = token.length === 1 ? count + 1 : Math.max(count, Number(token.slice(1)))
      if (count > 32766 || token === '?0') invalid('SQLite parameter index out of range')
    } else if (/^[:@$]/.test(token)) unsupported('named parameters, use ? or ?NNN')
    if (!verb) verb = token.toUpperCase()
    else if (depth === 0 && verb === 'WITH' && /^(SELECT|UPDATE|INSERT|REPLACE|DELETE)$/i.test(token))
      verb = token.toUpperCase()
  }
  if (['BEGIN', 'COMMIT', 'END', 'ROLLBACK', 'SAVEPOINT', 'RELEASE'].includes(verb))
    invalid('Use the connection transaction methods')
  return { count, verb, changes: ['INSERT', 'UPDATE', 'DELETE', 'REPLACE'].includes(verb) }
}
