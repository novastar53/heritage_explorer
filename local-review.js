'use strict';

const localReviewAvailable = (async () => {
  // The review server binds to loopback, and static copies never advertise it.
  if (!['localhost', '127.0.0.1', '[::1]'].includes(location.hostname)) return false;
  try {
    const response = await fetch('api/site-lists', { cache: 'no-store', signal: AbortSignal.timeout(5000) });
    return response.ok && Array.isArray((await response.json()).lists);
  } catch {
    return false;
  }
})();

localReviewAvailable.then(available => {
  for (const element of document.querySelectorAll('[data-local-review]')) element.hidden = !available;
});
