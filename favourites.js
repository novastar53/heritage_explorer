'use strict';

const Favourites = (() => {
  const prefix = 'private:';
  const isPublicList = name => !/\bfavou?rites?\b/i.test(name);
  const listeners = new Set();
  let backend, user, stopListening;
  let lists = [];
  let notice = '';
  let busy = false;
  let currentSite;
  let dialog, listArea, form, transfer, feedback;

  function siteId(site) {
    return site.pid || site.ext_id || (Number.isFinite(site.lat) && Number.isFinite(site.lng)
      ? `${site.lat.toFixed(4)},${site.lng.toFixed(4)}` : site.google_place_id || '');
  }

  const element = (tag, text) => {
    const node = document.createElement(tag);
    if (text) node.textContent = text;
    return node;
  };
  function button(label, action) {
    const node = element('button', label);
    node.type = 'button';
    node.addEventListener('click', action);
    return node;
  }
  function publish() {
    const state = { available: Boolean(backend), signedIn: Boolean(user), lists };
    for (const listener of listeners) listener(state);
    if (dialog?.open) renderDialog();
  }
  function subscribe(listener) {
    listeners.add(listener);
    listener({ available: Boolean(backend), signedIn: Boolean(user), lists });
  }

  async function digest(name) {
    const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(name.toLowerCase()));
    return Array.from(new Uint8Array(hash), byte => byte.toString(16).padStart(2, '0')).join('');
  }
  function collectionFor(account) {
    return backend.sdk.collection(backend.db, 'users', account.uid, 'favourites');
  }
  async function saveLists(input, account) {
    const prepared = await Promise.all(input.map(async ({ name, siteIds }) => ({ name, siteIds, id: await digest(name) })));
    if (!account || user !== account) throw new Error('Sign in again to save your lists.');
    const { sdk, db } = backend;
    const collection = collectionFor(account);
    const batch = sdk.writeBatch(db);
    for (const { name, siteIds, id } of prepared) {
      batch.set(sdk.doc(collection, id), { name, siteIds: sdk.arrayUnion(...siteIds) }, { merge: true });
    }
    await batch.commit();
  }
  async function run(action, success = '') {
    if (busy) return;
    busy = true;
    notice = '';
    renderDialog();
    try {
      await action();
      notice = success;
    } catch (error) {
      const messages = {
        'auth/popup-blocked': 'Allow pop-ups for Heritage Explorer and try again.',
        'auth/operation-not-allowed': 'Google sign-in is awaiting setup for this deployment.',
        'auth/unauthorized-domain': 'Google sign-in has not been enabled for this address.',
        'auth/popup-closed-by-user': 'Sign-in was cancelled.',
        'permission-denied': 'The favourites could not be saved. Check your sign-in and try again.',
      };
      notice = messages[error.code] || error.message || 'The request could not be completed.';
    } finally {
      busy = false;
      if (dialog.open) renderDialog();
    }
  }

  function importFile(account, file) {
    return run(async () => {
      if (file.size > 2 * 1024 * 1024) throw new Error('Choose a favourites export smaller than 2 MB.');
      const data = JSON.parse(await file.text());
      if (data.format !== 'heritage-explorer-favourites-v1' || !Array.isArray(data.lists) || !data.lists.length || data.lists.length > 100) {
        throw new Error('Choose a Heritage Explorer favourites export.');
      }
      const input = data.lists.map(list => {
        const name = typeof list?.name === 'string' ? list.name.trim() : '';
        if (!name || name.length > 100 || !Array.isArray(list.siteIds) || list.siteIds.length > 5000
          || list.siteIds.some(id => typeof id !== 'string' || !id || id.length > 256)) {
          throw new Error('The export contains an invalid list.');
        }
        return { name, siteIds: [...new Set(list.siteIds)] };
      });
      await saveLists(input, account);
    }, 'Favourites imported.');
  }

  function toggleMembership(list, site, existing) {
    const account = user;
    return run(async () => {
      if (!account || user !== account) throw new Error('Sign in again to save your favourites.');
      const sdk = backend.sdk;
      const change = existing.length ? sdk.arrayRemove(...existing) : sdk.arrayUnion(site.id);
      await sdk.updateDoc(sdk.doc(collectionFor(account), list.id), { siteIds: change });
    });
  }

  function renderDialog() {
    const site = currentSite;
    form.hidden = !user;
    transfer.hidden = !user || Boolean(site);
    listArea.replaceChildren();
    feedback.textContent = notice;
    if (!user) {
      const signIn = button('Sign in with Google', () => run(() => {
        const provider = new backend.authSdk.GoogleAuthProvider();
        provider.setCustomParameters({ prompt: 'select_account' });
        return backend.authSdk.signInWithPopup(backend.auth, provider);
      }));
      signIn.disabled = busy;
      const row = element('li');
      row.append(signIn);
      listArea.append(row);
      return;
    }
    for (const list of lists) {
      const row = element('li');
      const link = element('a', `${list.name} (${list.siteIds.length})`);
      link.href = `viewer.html?list=${encodeURIComponent(prefix + list.id)}`;
      row.append(link);
      if (site) {
        const existing = site.ids.filter(id => list.siteIds.includes(id));
        const selected = existing.length > 0;
        const toggle = button(selected ? 'Remove' : 'Add', () => toggleMembership(list, site, existing));
        toggle.setAttribute('aria-label', `${selected ? 'Remove from' : 'Add to'} ${list.name}`);
        toggle.disabled = busy;
        row.append(toggle);
      }
      listArea.append(row);
    }
    form.querySelector('button').disabled = busy;
    transfer.querySelector('input').disabled = busy;
    transfer.querySelector('button').disabled = busy;
  }

  function open(site = '') {
    if (!backend) return;
    const id = typeof site === 'string' ? site : site && siteId(site);
    currentSite = id ? { id, ids: [...new Set([id, site?.ext_id].filter(Boolean))] } : null;
    notice = '';
    if (!dialog) {
      dialog = document.createElement('dialog');
      dialog.className = 'favourites-dialog';
      dialog.setAttribute('aria-labelledby', 'favourites-heading');
      const heading = element('h2', 'My favourites');
      heading.id = 'favourites-heading';
      const close = button('Close', () => dialog.close());
      close.autofocus = true;
      const header = element('header');
      header.append(heading, close);
      listArea = element('ul');
      form = element('form');
      const name = element('input');
      name.maxLength = 100;
      name.required = true;
      name.placeholder = 'New list name';
      name.setAttribute('aria-label', 'New list name');
      const create = element('button', 'Create list');
      create.type = 'submit';
      form.append(name, create);
      form.addEventListener('submit', event => {
        event.preventDefault();
        const title = name.value.trim();
        if (!title) return;
        const account = user;
        const siteIds = currentSite ? [currentSite.id] : [];
        run(async () => {
          await saveLists([{ name: title, siteIds }], account);
          name.value = '';
        });
      });
      feedback = element('p');
      feedback.setAttribute('role', 'status');
      transfer = element('div');
      const importer = element('label', 'Import favourites');
      const file = element('input');
      file.type = 'file';
      file.accept = '.json,application/json';
      file.addEventListener('change', () => {
        if (file.files[0]) importFile(user, file.files[0]);
        file.value = '';
      });
      importer.append(file);
      transfer.append(importer, button('Sign out', () => run(() => backend.authSdk.signOut(backend.auth))));
      dialog.append(header, listArea, form, transfer, feedback);
      document.body.append(dialog);
    }
    renderDialog();
    if (!dialog.open) dialog.showModal();
  }

  async function initialize() {
    try {
      const response = await fetch('firebase-config.json');
      if (!response.ok) return;
      const config = await response.json();
      if (!config.apiKey || !config.projectId || !config.authDomain || !config.appId) return;
      const root = 'https://www.gstatic.com/firebasejs/12.6.0';
      const [appSdk, authSdk, sdk] = await Promise.all(['app', 'auth', 'firestore'].map(name => import(`${root}/firebase-${name}.js`)));
      const app = appSdk.initializeApp(config);
      backend = { auth: authSdk.getAuth(app), db: sdk.getFirestore(app), authSdk, sdk };
      authSdk.onAuthStateChanged(backend.auth, account => {
        if (stopListening) stopListening();
        user = account;
        lists = [];
        if (account) {
          stopListening = sdk.onSnapshot(collectionFor(account), snapshot => {
            if (user !== account) return;
            lists = snapshot.docs.map(doc => ({ ...doc.data(), id: doc.id }))
              .filter(list => typeof list.name === 'string' && Array.isArray(list.siteIds))
              .sort((a, b) => a.name.localeCompare(b.name));
            publish();
          }, () => {
            if (user !== account) return;
            lists = [];
            notice = 'Could not load your favourites.';
            publish();
          });
        }
        publish();
      });
      publish();
    } catch (error) {
      console.error('Favourites could not be initialized', error);
    }
  }

  for (const host of document.querySelectorAll('[data-favourites-account]')) {
    host.addEventListener('click', () => open());
    subscribe(state => {
      host.hidden = !state.available;
      host.textContent = state.signedIn ? 'My favourites' : 'Sign in';
    });
  }
  initialize();
  return { prefix, isPublicList, siteId, subscribe, open };
})();
