const byId = id => document.getElementById(id);
const category = byId('category');
const items = byId('items');
const scan = byId('scan');
const search = byId('search');
const possible = byId('possible');
let page = 1;
let revision = 0;
let rendered = '';
let poll;

async function request(path = '', body) {
  const response = await fetch('api/discovery' + path, body === undefined ? {} : {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.headers.get('Content-Type')?.includes('application/json')) {
    throw new Error('Start Heritage Explorer with python3 serve.py to use the review page.');
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'The local server could not complete the request.');
  return data;
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function link(label, url) {
  const node = element('a', label);
  node.href = url;
  node.target = '_blank';
  node.rel = 'noopener noreferrer';
  return node;
}

function listChoice(name, checked = false, evidence = '', evidenceId = '') {
  const label = element('label', '', 'suggestion');
  const checkbox = element('input');
  checkbox.type = 'checkbox';
  checkbox.value = name;
  checkbox.checked = checked;
  label.append(checkbox, element('span', name));
  if (evidence) {
    const note = element('span', evidence, 'note');
    note.id = evidenceId;
    checkbox.setAttribute('aria-describedby', evidenceId);
    label.append(note);
  }
  return label;
}

function listPicker(item, filter, categories) {
  const lists = element('fieldset', '', 'suggestions');
  lists.append(element('legend', 'Suggested lists'));
  const defaultList = item.suggestions.find(s => s.category === filter && !filter.startsWith('favourite '))
    || item.suggestions.find(s => !s.category.startsWith('favourite '));
  for (const suggestion of item.suggestions) {
    const evidence = [suggestion.reason, suggestion.review].filter(Boolean).join(' ');
    lists.append(listChoice(suggestion.category, suggestion === defaultList, evidence, suggestion.id + '-evidence'));
  }

  const suggestions = new Set(item.suggestions.map(suggestion => suggestion.category));
  const otherCategories = categories.filter(name => !suggestions.has(name));
  if (otherCategories.length) {
    const disclosure = element('details', '', 'other-lists');
    const summary = element('summary', 'Other lists');
    const options = element('div', '', 'other-list-options');
    disclosure.append(summary, options);
    disclosure.addEventListener('toggle', () => {
      if (disclosure.open && !options.childElementCount) {
        options.append(...otherCategories.map(name => listChoice(name)));
      }
    });
    options.addEventListener('change', () => {
      const count = options.querySelectorAll('input:checked').length;
      summary.textContent = count ? 'Other lists (' + count + ' selected)' : 'Other lists';
    });
    lists.append(disclosure);
  }
  return lists;
}

function renderCard(item, filter, categories) {
  const record = item.record;
  const card = element('article');
  card.append(element('h2', record.name));
  const details = [record.source_label, record.note, record.tags].filter(Boolean).join(' · ');
  if (details) card.append(element('p', details, 'note'));
  if (item.mapped) card.append(element('p', 'In the Explorer’s source data.', 'meta'));
  if (item.nearby) {
    const near = element('p', 'Possible existing site · ', 'notice');
    const label = item.nearby.name + ' (' + item.nearby.meters + ' m)';
    near.append(item.nearby.url ? link(label, item.nearby.url) : label);
    card.append(near);
  }

  const links = element('div', '', 'links');
  links.append(link('Check location', record.url));
  if (record.source_url && record.source_url !== record.url) links.append(link('Open source', record.source_url));
  card.append(links);
  const lists = listPicker(item, filter, categories);
  card.append(lists);

  const actions = element('div', '', 'actions');
  const add = element('button', 'Add to selected lists', 'primary');
  const dismiss = element('button', 'Dismiss');
  const known = element('button', 'Already listed');
  add.type = dismiss.type = known.type = 'button';
  add.setAttribute('aria-label', 'Add ' + record.name + ' to selected lists');
  dismiss.setAttribute('aria-label', 'Dismiss ' + record.name);
  known.setAttribute('aria-label', 'Mark ' + record.name + ' as already listed');
  const buttons = [add, dismiss, known];
  const selected = () => Array.from(lists.querySelectorAll('input:checked'), choice => choice.value);
  const update = () => { add.disabled = selected().length === 0; };
  lists.addEventListener('change', update);
  update();
  add.addEventListener('click', () => decide(item, 'approve', buttons, lists, selected(), update));
  dismiss.addEventListener('click', () => decide(item, 'dismiss', buttons, lists, [], update));
  known.addEventListener('click', () => decide(item, 'known', buttons, lists, [], update));
  actions.append(add, dismiss, known);
  card.append(actions);
  return card;
}

async function refresh() {
  const token = ++revision;
  clearTimeout(poll);
  const filter = category.value;
  try {
    const params = new URLSearchParams({ category: filter, page, possible: possible.checked ? '1' : '0' });
    const data = await request('?' + params);
    if (token !== revision) return;
    if (byId('status').textContent !== data.job.message) byId('status').textContent = data.job.message;
    scan.disabled = search.disabled = data.job.running;
    const options = [new Option('All lists (' + data.site_total.toLocaleString() + ')', '')];
    for (const [name, count] of Object.entries(data.counts)) {
      options.push(new Option(name + ' (' + count.toLocaleString() + ')', name));
    }
    category.replaceChildren(...options);
    category.value = filter;
    page = data.page;
    byId('possible-filter').hidden = !data.possible && !possible.checked;
    byId('possible-label').textContent = 'Show possible matches (' + data.possible.toLocaleString() + ')';
    byId('summary').textContent = data.total
      ? data.total.toLocaleString() + ' awaiting review'
      : filter ? 'No candidates for this list yet.' : 'No candidates awaiting review.';
    const categories = Object.keys(data.counts);
    const signature = JSON.stringify([filter, categories, data.items.map(item => [item.id, item.suggestions])]);
    if (rendered !== signature) {
      items.replaceChildren(...data.items.map(item => renderCard(item, filter, categories)));
      rendered = signature;
    }
    byId('pages').hidden = data.pages <= 1;
    byId('page').textContent = 'Page ' + data.page + ' of ' + data.pages;
    byId('prev').disabled = page <= 1;
    byId('next').disabled = page >= data.pages;
    if (data.job.running) poll = setTimeout(refresh, 1100);
  } catch (error) {
    if (token !== revision) return;
    byId('error').textContent = error.message;
    scan.disabled = search.disabled = true;
  }
}

async function start(online) {
  byId('error').textContent = '';
  scan.disabled = search.disabled = true;
  try {
    await request('/scan', { online, category: category.value, region: byId('region').value });
    page = 1;
    await refresh();
  } catch (error) {
    byId('error').textContent = error.message;
    scan.disabled = search.disabled = false;
  }
}

async function decide(item, action, buttons, lists, categories, update) {
  byId('error').textContent = '';
  buttons.forEach(button => { button.disabled = true; });
  lists.disabled = true;
  const approve = action === 'approve';
  const known = action === 'known';
  try {
    await request('/decision', { id: item.id, approve, known, ...(approve ? { categories } : {}) });
    await refresh();
    byId('status').textContent = approve ? 'Added ' + item.record.name + ' to ' + categories.join(', ') + '.'
      : known ? 'Marked ' + item.record.name + ' as already listed.' : 'Candidate dismissed.';
  } catch (error) {
    byId('error').textContent = error.message;
    buttons.forEach(button => { button.disabled = false; });
    lists.disabled = false;
    update();
  }
}

scan.addEventListener('click', () => start(false));
search.addEventListener('click', () => start(true));
category.addEventListener('change', () => { page = 1; refresh(); });
possible.addEventListener('change', () => { page = 1; refresh(); });
byId('prev').addEventListener('click', () => { page--; refresh(); });
byId('next').addEventListener('click', () => { page++; refresh(); });
refresh();
