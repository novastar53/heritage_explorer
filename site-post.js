'use strict';

const SitePost = (() => {
  const details = new WeakMap();
  const drafts = new WeakMap();
  const photoSelections = new WeakMap();
  const maxPhotos = 4;
  const maxPhotoBytes = 5_000_000;
  const sentences = new Intl.Segmenter('en', { granularity: 'sentence' });
  const graphemes = new Intl.Segmenter(undefined, { granularity: 'grapheme' });
  let activeSite;
  let activeList;

  function textWeight(text) {
    return text.replace(/[^\x00-\x7F]/gu, 'xx').length;
  }

  function fitDraft(text, limit) {
    let excerpt = '';
    let weight = 0;
    for (const { segment } of graphemes.segment(text)) {
      weight += textWeight(segment);
      if (weight > limit) {
        const lastSpace = excerpt.lastIndexOf(' ');
        if (lastSpace > excerpt.length - 20) excerpt = excerpt.slice(0, lastSpace);
        return excerpt.trimEnd() + '…';
      }
      if (weight <= limit - 2) excerpt += segment;
    }
    return text;
  }

  function descriptionText(value) {
    const line = (value || '').replace(/\s+/g, ' ').trim();
    const link = /(?:\b\w+:\/\/|\bwww\.|\b[\w-]+\.(?:com|org|net|gov|edu|in|io)(?:\/|\b))/i;
    const address = /\b(?:\d{5,6}|[23456789CFGHJMPQRVWX]{4,8}\+[23456789CFGHJMPQRVWX]{2,3}|(?:located|situated) at\s+\d+)\b/i;
    const street = /\b\d{1,4}[a-z]?\s+(?:[\w.'-]+\s+){1,5}(?:street|st|road|rd|lane|ln|avenue|ave|drive|dr|boulevard|blvd|marg)\b/i;
    const coordinates = /-?\d{1,3}\.\d{2,}\s*,\s*-?\d{1,3}\.\d{2,}/;
    return link.test(line) || address.test(line) || street.test(line) || coordinates.test(line) ? '' : line;
  }

  function makeDescription(site, list) {
    const wiki = details.get(site)?.wiki;
    const name = descriptionText(site.name) || descriptionText(wiki?.title) || 'Heritage site';
    for (const { segment } of sentences.segment(wiki?.extract || '')) {
      const summary = descriptionText(segment);
      if (!summary) continue;
      return summary.toLowerCase().startsWith(name.toLowerCase())
        ? summary
        : name + '\n\n' + summary;
    }

    const eras = (site.eras || []).filter(era => era !== 'unclassified')
      .map(era => descriptionText(era.replaceAll('-', ' '))).filter(Boolean);
    const listText = list ? `Listed in Heritage Explorer under ${list}.` : '';
    const eraText = eras.length ? `Era tags include ${eras.join(', ')}.` : '';
    return [name, [listText, eraText].filter(Boolean).join(' ')].filter(Boolean).join('\n\n');
  }

  function listHashtag(list) {
    const words = list.normalize('NFC').match(/[\p{L}\p{N}][\p{L}\p{M}\p{N}]*/gu) || [];
    const label = words.map(word => word.replace(/^\p{L}/u, letter => letter.toUpperCase())).join('');
    return /\p{L}/u.test(label) && textWeight(label) <= 80 ? '#' + label : '';
  }

  function makeDraft(site, preferredList) {
    const categories = site.categories || [];
    const selected = categories.includes(preferredList) ? descriptionText(preferredList) : '';
    const list = selected || categories.map(descriptionText).find(Boolean) || '';
    const tag = listHashtag(list);
    const footer = tag ? '\n\n' + tag : '';
    // Leave room in the default draft for both the hashtag and the user's edits.
    return fitDraft(makeDescription(site, list), 230 - textWeight(footer)) + footer;
  }

  const dialog = document.createElement('dialog');
  dialog.className = 'site-post';
  dialog.setAttribute('aria-labelledby', 'site-post-title');
  dialog.innerHTML = `
    <form action="https://x.com/intent/tweet" method="get" target="_blank" rel="noopener noreferrer">
      <h2 id="site-post-title">Draft an X post</h2>
      <label for="site-post-text">Post text</label>
      <textarea id="site-post-text" name="text" rows="7" required autofocus></textarea>
      <fieldset class="site-post-photos">
        <legend>Site photos</legend>
        <p id="site-post-photo-status" role="status"></p>
        <div class="site-post-photo-grid"></div>
        <p id="site-post-photo-help" hidden>Download the selected photos and add them using X’s media button. Include the photo credits when you publish.</p>
      </fieldset>
      <p>Review and publish in X’s composer.</p>
      <div class="site-post-actions">
        <button type="button">Close</button>
        <button type="submit">Post on X</button>
      </div>
    </form>`;
  document.body.append(dialog);

  const text = dialog.querySelector('textarea');
  const submit = dialog.querySelector('[type="submit"]');
  const photoGrid = dialog.querySelector('.site-post-photo-grid');
  const photoStatus = dialog.querySelector('#site-post-photo-status');
  const photoHelp = dialog.querySelector('#site-post-photo-help');
  dialog.querySelector('.site-post-actions [type="button"]').addEventListener('click', () => dialog.close());
  text.addEventListener('input', () => {
    drafts.set(activeSite, text.value);
    submit.disabled = !text.value.trim();
  });

  function commonsImage(url) {
    return /^https:\/\/(?:upload|thumb)\.wikimedia\.org\/wikipedia\/commons\/[^?#]+\.(?:jpe?g|png)(?:\?[^#]*)?$/i.test(url || '');
  }

  function shareablePhoto(photo) {
    if (photo.google || !/^https:\/\/commons\.wikimedia\.org\/wiki\/File:/i.test(photo.page || '')) return false;
    if (!commonsImage(photo.thumb)) return false;
    const license = photo.licenseUrl || '';
    return /^public domain$/i.test(photo.license)
      || /^https:\/\/creativecommons\.org\/publicdomain\/zero\/1\.0\/?$/i.test(license)
      || (Boolean(photo.attribution || photo.artist)
        && /^https:\/\/creativecommons\.org\/licenses\/by(?:-sa)?\/\d\.\d\/?$/i.test(license));
  }

  async function downloadPhoto(photo) {
    const canUseOriginal = commonsImage(photo.full) && photo.size > 0 && photo.size <= maxPhotoBytes;
    const url = canUseOriginal ? photo.full : photo.thumb;
    const response = await fetch(url);
    if (!response.ok) throw new Error('Image download failed');
    const image = await response.blob();
    if (!['image/jpeg', 'image/png'].includes(image.type) || image.size > maxPhotoBytes) {
      throw new Error('Image format or size is unsupported');
    }
    const link = document.createElement('a');
    link.href = URL.createObjectURL(image);
    link.download = photo.name.replace(/[\\/:*?"<>|]/g, '-') + (image.type === 'image/png' ? '.png' : '.jpg');
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 60_000);
  }

  function downloadActions(photo, actions, status) {
    const credit = photo.attribution || photo.artist;
    const download = document.createElement('button');
    download.type = 'button';
    download.textContent = 'Download';
    download.setAttribute('aria-label', 'Download ' + photo.name);
    const copy = document.createElement('button');
    copy.type = 'button';
    copy.textContent = 'Copy credit';
    copy.setAttribute('aria-label', 'Copy credit for ' + photo.name);
    download.addEventListener('click', async () => {
      download.disabled = true;
      status.textContent = 'Downloading…';
      try {
        await downloadPhoto(photo);
        status.textContent = 'Download started.';
      } catch {
        status.textContent = 'Download unavailable. Open the source to save the photo.';
      } finally {
        download.disabled = false;
      }
    });
    copy.addEventListener('click', async () => {
      const creditText = [photo.name, credit, photo.license, photo.page, photo.licenseUrl].filter(Boolean);
      try {
        await navigator.clipboard.writeText(creditText.join(' · '));
        status.textContent = 'Credit copied.';
      } catch {
        status.textContent = 'Open the source to copy the credit.';
      }
    });
    actions.append(download, copy);
  }

  function linkAction(photo, actions, status) {
    const url = photo.google ? photo.source : photo.page;
    if (!url) {
      status.textContent = 'Source link unavailable.';
      return;
    }
    const add = document.createElement('button');
    add.type = 'button';
    add.textContent = photo.google ? 'Add Maps link to draft' : 'Add source link to draft';
    add.addEventListener('click', () => {
      if (text.value.split(/\s+/).includes(url)) {
        status.textContent = 'Link already in draft.';
        return;
      }
      text.value = [text.value.trimEnd(), url].filter(Boolean).join('\n\n');
      text.dispatchEvent(new Event('input'));
      status.textContent = 'Link added to draft.';
    });
    actions.append(add);
  }

  function photoCard(photo) {
    const card = document.createElement('div');
    card.className = 'site-post-photo';
    const label = document.createElement('label');
    const image = document.createElement('img');
    image.src = photo.thumb;
    image.alt = '';
    image.loading = 'lazy';
    const checkbox = document.createElement('input');
    checkbox.type = 'checkbox';
    const name = document.createElement('span');
    name.className = 'site-post-photo-name';
    name.textContent = photo.name;
    label.append(image, checkbox, name);

    const actions = document.createElement('div');
    actions.className = 'site-post-photo-actions';
    const credit = document.createElement('p');
    credit.className = 'site-post-photo-credit';
    if (photo.google) {
      credit.append(SiteMedia.googlePhotoCredit(photo.authors));
    } else if (photo.page) {
      const source = document.createElement('a');
      source.href = photo.page;
      source.target = '_blank';
      source.rel = 'noopener noreferrer';
      source.textContent = [photo.attribution || photo.artist, photo.license].filter(Boolean).join(' · ') || 'Photo source';
      credit.append(source);
    }

    const downloadable = shareablePhoto(photo);
    const status = document.createElement('p');
    status.setAttribute('role', 'status');
    if (downloadable) downloadActions(photo, actions, status);
    else linkAction(photo, actions, status);
    actions.append(status);
    card.append(label, credit, actions);
    return { card, checkbox, actions, id: photo.id, downloadable };
  }

  function renderPhotos(site) {
    photoGrid.replaceChildren();
    photoHelp.hidden = true;
    const photos = details.get(site)?.photos;
    if (!photos) {
      photoStatus.textContent = 'Looking for photos…';
      return;
    }
    const available = new Map(photos.map(photo => [photo.id, photo]));
    if (!available.size) {
      photoStatus.textContent = 'No photos found for this site.';
      return;
    }
    const selected = new Set([...(photoSelections.get(site) || [])].filter(id => available.has(id)));
    photoSelections.set(site, selected);
    const cards = [...available.values()].map(photoCard);
    function updateSelection() {
      photoStatus.textContent = `${selected.size} of ${maxPhotos} selected`;
      photoHelp.hidden = !cards.some(photo => photo.downloadable && selected.has(photo.id));
      for (const { checkbox, actions, id } of cards) {
        checkbox.checked = selected.has(id);
        checkbox.disabled = !checkbox.checked && selected.size >= maxPhotos;
        actions.hidden = !checkbox.checked;
      }
    }
    for (const { card, checkbox, id } of cards) {
      checkbox.addEventListener('change', () => {
        if (checkbox.checked) selected.add(id);
        else selected.delete(id);
        updateSelection();
      });
      photoGrid.append(card);
    }
    updateSelection();
  }

  function button(site, preferredList) {
    const trigger = document.createElement('button');
    trigger.type = 'button';
    trigger.className = 'site-post-trigger';
    trigger.textContent = 'Draft an X post';
    trigger.setAttribute('aria-haspopup', 'dialog');
    trigger.addEventListener('click', () => {
      activeSite = site;
      activeList = preferredList;
      text.value = drafts.get(site) ?? makeDraft(site, activeList);
      submit.disabled = !text.value.trim();
      renderPhotos(site);
      dialog.showModal();
    });
    return trigger;
  }

  function update(site, info, photos = SiteMedia.galleryPhotos(site, info)) {
    details.set(site, { wiki: info.wiki, photos });
    if (dialog.open && activeSite === site) {
      if (!drafts.has(site)) text.value = makeDraft(site, activeList);
      renderPhotos(site);
    }
  }

  return { button, update };
})();
