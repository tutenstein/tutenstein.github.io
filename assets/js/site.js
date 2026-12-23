/* Salih Enes Metin — small progressive enhancements. The site works without this file. */
(() => {
  const header = document.querySelector('.site-header');

  // Header: border once the page scrolls, and the mobile menu.
  if (header) {
    const onScroll = () => header.classList.toggle('is-scrolled', window.scrollY > 4);
    onScroll();
    window.addEventListener('scroll', onScroll, { passive: true });

    const toggle = header.querySelector('.nav-toggle');
    const nav = header.querySelector('.site-nav');
    if (toggle && nav) {
      const setOpen = (open) => {
        header.classList.toggle('is-open', open);
        toggle.setAttribute('aria-expanded', String(open));
        toggle.setAttribute('aria-label', open ? 'Close menu' : 'Open menu');
      };
      toggle.addEventListener('click', () => setOpen(!header.classList.contains('is-open')));
      nav.addEventListener('click', (e) => { if (e.target.closest('a')) setOpen(false); });
      document.addEventListener('keydown', (e) => {
        if (e.key === 'Escape' && header.classList.contains('is-open')) { setOpen(false); toggle.focus(); }
      });
      const wide = window.matchMedia('(min-width: 981px)');
      const onWide = (e) => { if (e.matches) setOpen(false); };
      if (wide.addEventListener) wide.addEventListener('change', onWide); else wide.addListener(onWide);
    }
  }

  // Theme switch. A small script in <head> has already applied the saved theme, or the system one.
  const themeToggle = document.querySelector('.theme-toggle');
  if (themeToggle) {
    const root = document.documentElement;
    const systemDark = window.matchMedia('(prefers-color-scheme: dark)');
    const systemTheme = () => (systemDark.matches ? 'dark' : 'light');
    const saved = () => { try { return localStorage.getItem('theme'); } catch (e) { return null; } };
    const save = (theme) => {
      try {
        // Choosing the system's own theme goes back to following the system.
        if (theme === systemTheme()) localStorage.removeItem('theme'); else localStorage.setItem('theme', theme);
      } catch (e) { /* storage blocked: the choice lasts for this page only */ }
    };
    const apply = (theme) => {
      root.classList.add('theme-switching');
      root.setAttribute('data-theme', theme);
      const label = theme === 'dark' ? 'Switch to light theme' : 'Switch to dark theme';
      themeToggle.setAttribute('aria-label', label);
      themeToggle.title = label;
      document.querySelectorAll('meta[name="theme-color"]').forEach((meta) => meta.setAttribute('content', theme === 'dark' ? '#0b0d10' : '#fafaf8'));
      requestAnimationFrame(() => requestAnimationFrame(() => root.classList.remove('theme-switching')));
    };
    apply(root.getAttribute('data-theme') === 'dark' ? 'dark' : 'light');
    themeToggle.addEventListener('click', () => {
      const next = root.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
      apply(next);
      save(next);
    });
    const onSystemChange = () => { if (!saved()) apply(systemTheme()); };
    if (systemDark.addEventListener) systemDark.addEventListener('change', onSystemChange); else systemDark.addListener(onSystemChange);
  }

  // Email links: the address is not in the HTML, so bots that read the page source don't find it.
  // It is put together on the first hover, focus, touch or click. Without JavaScript the link goes to
  // the contact section, where the address is written out in words.
  const address = ['metin.salihenes', 'gmail.com'].join(String.fromCharCode(64));
  document.querySelectorAll('a[data-mail]').forEach((link) => {
    const query = link.dataset.mail ? '?' + link.dataset.mail : '';
    const setAddress = () => { link.href = 'mailto:' + address + query; };
    ['pointerover', 'pointerdown', 'touchstart', 'focus', 'click'].forEach((type) => link.addEventListener(type, setAddress, { passive: true }));
  });

  // Home page: mark the navigation link of the section in view.
  const links = Array.from(document.querySelectorAll('.site-nav a[href^="#"]'));
  const sections = links.map((a) => document.getElementById(a.getAttribute('href').slice(1))).filter(Boolean);
  if ('IntersectionObserver' in window && sections.length) {
    const last = sections[sections.length - 1].id;
    let current = null;
    // The last section is short, so it never reaches the middle band: mark it once the page bottom is reached.
    const atBottom = () => window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 4;
    const render = () => {
      const id = atBottom() ? last : current;
      links.forEach((a) => a.classList.toggle('is-active', a.getAttribute('href').slice(1) === id));
    };
    const observer = new IntersectionObserver((entries) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) current = entry.target.id;
        else if (current === entry.target.id) current = null;
      });
      render();
    }, { rootMargin: '-40% 0px -55% 0px' });
    sections.forEach((s) => observer.observe(s));
    window.addEventListener('scroll', render, { passive: true });
  }

  // Products: filter websites and apps.
  const bar = document.querySelector('[data-filter-bar]');
  if (bar) {
    const items = Array.from(document.querySelectorAll('[data-kind]'));
    bar.hidden = false;
    bar.addEventListener('click', (e) => {
      const button = e.target.closest('button[data-filter]');
      if (!button) return;
      const kind = button.dataset.filter;
      bar.querySelectorAll('button[data-filter]').forEach((b) => b.setAttribute('aria-pressed', String(b === button)));
      items.forEach((item) => { item.hidden = kind !== 'all' && item.dataset.kind !== kind; });
    });
  }
})();
