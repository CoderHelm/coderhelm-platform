import type { PageMatch } from './resolve';
import { SignupForm } from '../components/SignupForm';
import { CheckoutForm } from '../components/CheckoutForm';
import { ShelfCard } from '../components/ShelfCard';

type Props = { match: PageMatch };

/** One shelf, by its number. */
export function ShelfRenderer({ match }: Props) {
  return <ShelfCard slug={match.slug} />;
}

/** Every shelf. */
export function ShelfListRenderer({ match }: Props) {
  return <ul data-slug={match.slug}><li>Shelves</li></ul>;
}

/** The form a new member signs up with. */
export function MemberSignupRenderer({ match }: Props) {
  return <SignupForm next="/members/checkout" slug={match.slug} />;
}

/** Where a new member pays for the first year. */
export function MemberCheckoutRenderer({ match }: Props) {
  return <CheckoutForm slug={match.slug} />;
}

/** A notice to guests. */
export function NoticeRenderer({ match }: Props) {
  return <article>{match.slug}</article>;
}
