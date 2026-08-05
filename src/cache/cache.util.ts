import * as crypto from 'crypto';

// Sorts object keys recursively so the same logical filters always hash the
// same way regardless of property insertion order.
function stableStringify(value: any): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((v) => stableStringify(v)).join(',')}]`;
  }
  const keys = Object.keys(value).sort();
  return `{${keys
    .map((k) => `${JSON.stringify(k)}:${stableStringify(value[k])}`)
    .join(',')}}`;
}

export function hashKey(value: unknown): string {
  return crypto
    .createHash('sha1')
    .update(stableStringify(value))
    .digest('hex');
}

// Nothing empty is ever stored, so a "not found" can never outlive the next
// create: null, undefined, false and [] are all rejected.
export function isCacheable(value: unknown): boolean {
  if (value === null || value === undefined || value === false) {
    return false;
  }
  if (Array.isArray(value) && value.length === 0) {
    return false;
  }
  return true;
}

export function namespaceFamily(namespace: string): string {
  return namespace.split(':')[0];
}
