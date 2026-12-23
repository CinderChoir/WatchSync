import type { ControllerDetails } from './Privacy';

// FILL THIS IN BEFORE DEPLOYING — in a copy named Privacy.local.ts, not here:
//
//   cp frontend/src/components/Privacy.example.ts frontend/src/components/Privacy.local.ts
//
// The copy is picked up by the build and ignored by git, so your details never
// end up in the repository.
//
// Art. 13(1)(a)+(b) GDPR requires the controller's identity and contact
// details. For a private, non-commercial service there is no § 5 DDG
// ("Impressum") duty, so a postal address is not required — a real name plus a
// working contact address is enough. `address` may stay empty; the block is
// simply omitted then. `authority` should be the data-protection authority of
// the federal state you live in (Art. 77 GDPR); leaving it empty falls back to
// the generic pointer to the list of German authorities.
export const CONTROLLER: ControllerDetails = {
  name: '[Your full name]',
  address: [], // e.g. ['Musterstraße 1', '12345 Musterstadt', 'Deutschland']
  email: 'privacy@example.com',
  hoster: '',
  authority: '',
};
