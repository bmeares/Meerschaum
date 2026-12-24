/* Credential bytes stay in this native form. No Dash callback receives its inputs. */
(function () {
    'use strict';
    const secureTransport = () => location.protocol === 'https:' || (
        location.protocol === 'http:' && (location.hostname === 'localhost'
            || location.hostname === '[::1]' || /^127(?:\.\d{1,3}){3}$/.test(location.hostname))
    );
    document.addEventListener('click', function (event) {
        const launcher = event.target.closest('[data-team-secret-manager]');
        if (!launcher || document.querySelector('#team-secret-dialog')) return;
        const team = launcher.dataset.teamSecretManager;
        const endpoint = '/teams/' + encodeURIComponent(team) + '/secrets';
        const dialog = document.createElement('dialog');
        dialog.id = 'team-secret-dialog';
        dialog.setAttribute('aria-labelledby', 'team-secret-title');
        dialog.innerHTML = `
          <h2 id="team-secret-title" class="modal-title"></h2>
          <form autocomplete="off">
            <div class="mrsm-field">
              <label class="mrsm-field-label" for="team-secret-name">Secret name</label>
              <input id="team-secret-name" class="form-control" list="team-secret-names"
                     required maxlength="64" pattern="[A-Za-z][A-Za-z0-9_\\-]{0,63}">
              <datalist id="team-secret-names"></datalist>
            </div>
            <div class="mrsm-field">
              <label class="mrsm-field-label" for="team-secret-file">Credential file</label>
              <input id="team-secret-file" class="form-control" type="file">
            </div>
            <div class="mrsm-field">
              <label class="mrsm-field-label" for="team-secret-value">Or enter a value</label>
              <input id="team-secret-value" class="form-control" type="password" autocomplete="new-password">
            </div>
            <p role="status" aria-live="polite"></p>
            <div class="team-secret-actions">
              <button type="button" class="btn btn-outline-danger" data-remove>Delete</button>
              <button type="button" class="btn btn-secondary" data-close>Close</button>
              <button type="submit" class="btn btn-primary">Save</button>
            </div>
          </form>`;
        const form = dialog.querySelector('form');
        const name = form.querySelector('#team-secret-name');
        const file = form.querySelector('#team-secret-file');
        const value = form.querySelector('#team-secret-value');
        const message = form.querySelector('[role=status]');
        const controller = new AbortController();
        const currentTeamCookie = () => document.cookie.split('; ').find(item => item.startsWith('mrsm-team='));
        const initialTeam = currentTeamCookie();
        const initialPage = location.href;
        const current = () => launcher.isConnected && location.href === initialPage && currentTeamCookie() === initialTeam;
        async function request(url, options) {
            if (!secureTransport()) throw new Error('Team credentials require HTTPS.');
            if (!current()) { dialog.close(); throw new Error('Team selection changed.'); }
            const response = await fetch(url, {
                cache: 'no-store', credentials: 'same-origin', redirect: 'error',
                signal: controller.signal, ...options,
            });
            const result = await response.json();
            if (!response.ok || !result.success) throw new Error(result.message || 'Request failed.');
            return result;
        }
        async function refresh() {
            const result = await request(endpoint);
            const names = dialog.querySelector('datalist');
            names.replaceChildren(...result.names.map(item => new Option(item, item)));
        }
        async function change(remove) {
            if (!secureTransport()) { message.textContent = 'Team credentials require HTTPS.'; return; }
            if (!name.reportValidity()) return;
            const upload = file.files[0];
            if (!remove && Boolean(upload) === Boolean(value.value)) {
                message.textContent = 'Choose one file or enter a value.';
                return;
            }
            if (upload && !remove && upload.size > 65536) {
                message.textContent = 'Credential files must be 64 KiB or smaller.';
                return;
            }
            if (remove && !window.confirm('Delete ' + name.value + ' from ' + team + '?')) return;
            const buttons = form.querySelectorAll('button:not([data-close])');
            buttons.forEach(button => { button.disabled = true; });
            try {
                const options = remove ? {method: 'DELETE'} : {
                    method: 'PUT', body: upload || new TextEncoder().encode(value.value),
                    headers: {'Content-Type': 'application/octet-stream'},
                };
                const result = await request(endpoint + '/' + encodeURIComponent(name.value), options);
                form.reset();
                message.textContent = result.message;
                await refresh();
            } catch (error) { message.textContent = error.message; }
            finally { buttons.forEach(button => { button.disabled = false; }); }
        }
        form.onsubmit = function (submitEvent) { submitEvent.preventDefault(); change(false); };
        form.querySelector('[data-remove]').onclick = () => change(true);
        form.querySelector('[data-close]').onclick = () => dialog.close();
        // Every plugin and terminal in the team's sandbox can read them: the title says so.
        dialog.querySelector('h2').textContent = "Secrets all of " + team + "'s code can read";
        document.body.appendChild(dialog);
        const observer = new MutationObserver(() => { if (!current() && dialog.open) dialog.close(); });
        observer.observe(document.body, {childList: true, subtree: true});
        dialog.addEventListener('close', () => {
            observer.disconnect();
            controller.abort();
            form.reset();
            dialog.remove();
            if (launcher.isConnected) launcher.focus();
        }, {once: true});
        dialog.showModal();
        if (!secureTransport()) {
            form.querySelectorAll('input, button:not([data-close])').forEach(field => { field.disabled = true; });
            message.textContent = 'Team credentials require HTTPS.';
            return;
        }
        refresh().catch(error => { message.textContent = error.message; });
    });
})();
