export type LockResult =
  | { status: 'ACQUIRED'; token: string }
  | { status: 'COLLISION' };
