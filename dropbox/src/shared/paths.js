// Path rules shared by the server and the client.

/** Normalised relative path, or null if it is unsafe ('..', absolute, empty segments). */
export function cleanPath(p) {
  if (typeof p !== 'string' || !p.length || p.length > 1024) return null;
  const parts = p.replace(/\\/g, '/').split('/');
  if (parts.some((s) => s === '' || s === '.' || s === '..')) return null;
  return parts.join('/');
}

/** 'docs/notes.txt' -> "docs/notes (phone's conflicted copy 2026-12-04).txt" */
export function conflictedName(path, device, date = new Date()) {
  const slash = path.lastIndexOf('/');
  const dir = path.slice(0, slash + 1);
  const file = path.slice(slash + 1);
  const dot = file.lastIndexOf('.');
  const [base, ext] = dot > 0 ? [file.slice(0, dot), file.slice(dot)] : [file, ''];
  return `${dir}${base} (${device}'s conflicted copy ${date.toISOString().slice(0, 10)})${ext}`;
}
