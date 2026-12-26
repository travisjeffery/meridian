export type QuartermasterTaskStatus =
  | 'open'
  | 'in_progress'
  | 'blocked'
  | 'needs_me'
  | 'closed'
  | 'all';

export type QmSlashCommand =
  | { action: 'catchup' }
  | {
      action: 'tasks';
      status?: QuartermasterTaskStatus;
      repo?: string;
      limit?: number;
    }
  | {
      action: 'task';
      id: string;
      notes_limit?: number;
    }
  | {
      action: 'dispatch';
      id: string;
      agent?: string;
      model?: string;
      actor?: string;
      ttl?: string;
      verify?: boolean;
      candidates?: number;
    };

export type QmParseResult =
  | { ok: true; command: QmSlashCommand }
  | { ok: false; error: string };

const ALLOWED_STATUSES = new Set<string>([
  'open',
  'in_progress',
  'blocked',
  'needs_me',
  'closed',
  'all',
]);

const FORBIDDEN_CMD_RE = /[\r\n\0;|&$`'"\\()<>]/;
const TASK_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const REPO_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/;
const AGENT_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/;
const MODEL_RE = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$/;
const ACTOR_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
const TTL_RE = /^[1-9][0-9]{0,4}(m|h|d)$/;

export function isQmSlashCommand(raw: string): boolean {
  const trimmed = raw.trim();
  return trimmed === '/qm' || trimmed.startsWith('/qm ') || trimmed.startsWith('/qm\t');
}

function validateTaskId(id: string): string | null {
  if (!TASK_ID_RE.test(id) || id.includes('..')) {
    return `invalid task id '${id}'`;
  }
  return null;
}

function validateTtl(ttl: string): string | null {
  if (!TTL_RE.test(ttl)) {
    return `invalid ttl '${ttl}' (expected 1m..7d, e.g. 2h)`;
  }
  const unit = ttl.slice(-1);
  const amount = Number.parseInt(ttl.slice(0, -1), 10);
  const ok =
    (unit === 'm' && amount >= 1 && amount <= 7 * 24 * 60) ||
    (unit === 'h' && amount >= 1 && amount <= 7 * 24) ||
    (unit === 'd' && amount >= 1 && amount <= 7);
  if (!ok) {
    return `ttl '${ttl}' out of range (1m..7d)`;
  }
  return null;
}

function splitFlag(tok: string): [string, string | undefined] {
  const eq = tok.indexOf('=');
  if (eq > 0) {
    return [tok.slice(0, eq), tok.slice(eq + 1)];
  }
  return [tok, undefined];
}

export function parseQmSlashCommand(raw: string): QmParseResult {
  const trimmed = raw.trim();
  if (trimmed === '/qm') {
    return {
      ok: false,
      error:
        'Usage: /qm <catchup | tasks [--status S] [--repo R] [--limit N] | task <id> [--notes-limit N] | dispatch <id> [--agent A] [--model M] [--actor A] [--ttl T] [--verify] [--candidates N]>',
    };
  }
  if (!trimmed.startsWith('/qm ') && !trimmed.startsWith('/qm\t')) {
    return { ok: false, error: 'Command must start with /qm' };
  }
  const rest = trimmed.slice(3).trim();
  if (!rest) {
    return { ok: false, error: 'Missing /qm subcommand (catchup, tasks, task, dispatch)' };
  }
  if (FORBIDDEN_CMD_RE.test(rest)) {
    return { ok: false, error: 'Forbidden shell metacharacters or quotes in /qm command' };
  }

  const tokens = rest.split(/\s+/);
  const action = tokens[0];
  const args = tokens.slice(1);

  if (action === 'catchup') {
    if (args.length > 0) {
      return { ok: false, error: `Unexpected argument '${args[0]}' for /qm catchup` };
    }
    return { ok: true, command: { action: 'catchup' } };
  }

  if (action === 'tasks') {
    let status: QuartermasterTaskStatus | undefined;
    let repo: string | undefined;
    let limit: number | undefined;

    for (let i = 0; i < args.length; i++) {
      const [flag, inlineVal] = splitFlag(args[i]);
      const nextVal = (): string | null => {
        if (inlineVal !== undefined) return inlineVal;
        i += 1;
        return args[i] ?? null;
      };
      if (flag === '--status') {
        if (status !== undefined) return { ok: false, error: 'Duplicate --status flag' };
        const val = nextVal();
        if (!val || !ALLOWED_STATUSES.has(val)) {
          return {
            ok: false,
            error: 'Invalid --status (expected open, in_progress, blocked, needs_me, closed, all)',
          };
        }
        status = val as QuartermasterTaskStatus;
      } else if (flag === '--repo') {
        if (repo !== undefined) return { ok: false, error: 'Duplicate --repo flag' };
        const val = nextVal();
        if (!val || !REPO_RE.test(val) || val.includes('..') || val.includes('//') || val.endsWith('/')) {
          return { ok: false, error: `Invalid --repo '${val ?? ''}'` };
        }
        repo = val;
      } else if (flag === '--limit') {
        if (limit !== undefined) return { ok: false, error: 'Duplicate --limit flag' };
        const val = nextVal();
        if (!val || !/^\d+$/.test(val)) {
          return { ok: false, error: 'Invalid --limit (expected integer 1..500)' };
        }
        const n = Number.parseInt(val, 10);
        if (n < 1 || n > 500) {
          return { ok: false, error: 'Invalid --limit (expected integer 1..500)' };
        }
        limit = n;
      } else {
        return { ok: false, error: `Unknown option '${flag}' for /qm tasks` };
      }
    }
    return { ok: true, command: { action: 'tasks', status, repo, limit } };
  }

  if (action === 'task') {
    let id: string | undefined;
    let notes_limit: number | undefined;
    for (let i = 0; i < args.length; i++) {
      const tok = args[i];
      if (tok.startsWith('-')) {
        const [flag, inlineVal] = splitFlag(tok);
        if (flag === '--notes-limit') {
          if (notes_limit !== undefined) {
            return { ok: false, error: 'Duplicate --notes-limit flag' };
          }
          const val = inlineVal !== undefined ? inlineVal : args[++i];
          if (!val || !/^\d+$/.test(val)) {
            return { ok: false, error: 'Invalid --notes-limit (expected integer 1..500)' };
          }
          const n = Number.parseInt(val, 10);
          if (n < 1 || n > 500) {
            return { ok: false, error: 'Invalid --notes-limit (expected integer 1..500)' };
          }
          notes_limit = n;
        } else {
          return { ok: false, error: `Unknown option '${flag}' for /qm task` };
        }
      } else if (id === undefined) {
        id = tok;
      } else {
        return { ok: false, error: `Unexpected extra argument '${tok}'` };
      }
    }
    if (!id) {
      return { ok: false, error: 'Missing required task id: /qm task <id>' };
    }
    const idErr = validateTaskId(id);
    if (idErr) return { ok: false, error: idErr };
    return { ok: true, command: { action: 'task', id, notes_limit } };
  }

  if (action === 'dispatch') {
    let id: string | undefined;
    let agent: string | undefined;
    let model: string | undefined;
    let actor: string | undefined;
    let ttl: string | undefined;
    let verify = false;
    let candidates: number | undefined;

    for (let i = 0; i < args.length; i++) {
      const tok = args[i];
      if (tok.startsWith('-')) {
        const [flag, inlineVal] = splitFlag(tok);
        const nextVal = (): string | null => {
          if (inlineVal !== undefined) return inlineVal;
          i += 1;
          return args[i] ?? null;
        };
        if (flag === '--agent') {
          if (agent !== undefined) return { ok: false, error: 'Duplicate --agent flag' };
          const val = nextVal();
          if (!val || !AGENT_RE.test(val) || val.includes('..')) {
            return { ok: false, error: `Invalid --agent '${val ?? ''}'` };
          }
          agent = val;
        } else if (flag === '--model') {
          if (model !== undefined) return { ok: false, error: 'Duplicate --model flag' };
          const val = nextVal();
          if (!val || !MODEL_RE.test(val) || val.includes('..')) {
            return { ok: false, error: `Invalid --model '${val ?? ''}'` };
          }
          model = val;
        } else if (flag === '--actor') {
          if (actor !== undefined) return { ok: false, error: 'Duplicate --actor flag' };
          const val = nextVal();
          if (!val || !ACTOR_RE.test(val) || val.includes('..')) {
            return { ok: false, error: `Invalid --actor '${val ?? ''}'` };
          }
          actor = val;
        } else if (flag === '--ttl') {
          if (ttl !== undefined) return { ok: false, error: 'Duplicate --ttl flag' };
          const val = nextVal();
          if (!val) return { ok: false, error: 'Missing value for --ttl' };
          const ttlErr = validateTtl(val);
          if (ttlErr) return { ok: false, error: ttlErr };
          ttl = val;
        } else if (flag === '--verify') {
          if (inlineVal !== undefined) return { ok: false, error: '--verify takes no value' };
          verify = true;
        } else if (flag === '--candidates') {
          if (candidates !== undefined) {
            return { ok: false, error: 'Duplicate --candidates flag' };
          }
          const val = nextVal();
          if (!val || !/^\d+$/.test(val)) {
            return { ok: false, error: 'Invalid --candidates (expected integer 2..8)' };
          }
          const n = Number.parseInt(val, 10);
          if (n < 2 || n > 8) {
            return { ok: false, error: 'Invalid --candidates (expected integer 2..8)' };
          }
          candidates = n;
        } else {
          return { ok: false, error: `Unknown option '${flag}' for /qm dispatch` };
        }
      } else if (id === undefined) {
        id = tok;
      } else {
        return { ok: false, error: `Unexpected extra argument '${tok}'` };
      }
    }

    if (!id) {
      return { ok: false, error: 'Missing required task id: /qm dispatch <id>' };
    }
    const idErr = validateTaskId(id);
    if (idErr) return { ok: false, error: idErr };
    return {
      ok: true,
      command: { action: 'dispatch', id, agent, model, actor, ttl, verify, candidates },
    };
  }

  return {
    ok: false,
    error: `Unknown /qm action '${action}' (allowed: catchup, tasks, task, dispatch)`,
  };
}
