(function () {
  'use strict';
  $(function () {
    var panel = document.querySelector('.av-job-panel');
    if (!panel || panel.dataset.ready) return;
    panel.dataset.ready = 'true';
    function el(name) { return panel.querySelector('.av-job-' + name); }
    var isYaml = panel.dataset.module.endsWith('_yaml');
    var yamlFiles = isYaml ? Array.from(panel.querySelectorAll('.av-job-yaml-file')) : [];
    var yamlRunButtons = isYaml ? Array.from(panel.querySelectorAll('.av-job-yaml-run')) : [];
    var yamlAll = isYaml ? el('yaml-all') : null;
    if (isYaml) {
      var scheduleField = document.getElementById(panel.dataset.module + '_schedule_files');
      var scheduled = [];
      try { scheduled = JSON.parse(scheduleField.value); } catch (error) { /* Keep the saved value until edited. */ }
      if (panel.dataset.module === 'av_yaml') {
        var scheduleSave = el('schedule-save');
        var scheduleNotice = panel.querySelector('.av-yaml-schedule-notice');
        function showSavedSchedule(files) {
          document.getElementById('av_yaml_schedule_count').textContent = '저장된 예약 파일: ' + files.length + '개';
          var summary = document.getElementById('av_yaml_schedule_list');
          summary.textContent = '';
          files.forEach(function (filename) {
            var item = document.createElement('li');
            item.textContent = filename;
            summary.appendChild(item);
          });
        }
        showSavedSchedule(Array.isArray(scheduled) ? scheduled : []);
        scheduleSave.addEventListener('click', function () {
          if (scheduleSave.disabled) return;
          var selected = yamlFiles.filter(function (file) { return file.checked; }).map(function (file) { return file.value; });
          scheduleSave.disabled = true;
          scheduleNotice.textContent = '예약 대상 저장 중…';
          $.ajax({
            url: '/' + encodeURIComponent(panel.dataset.package) + '/ajax/setting_save',
            type: 'POST', dataType: 'json',
            data: {av_yaml_schedule_files: JSON.stringify(selected)},
            success: function (saved) {
              if (saved === true) {
                scheduleField.value = JSON.stringify(selected);
                showSavedSchedule(selected);
                scheduleNotice.textContent = '예약 대상을 저장했습니다.';
              } else {
                scheduleNotice.textContent = '예약 대상을 저장하지 못했습니다.';
              }
            },
            error: function () { scheduleNotice.textContent = '예약 대상 저장 응답을 확인하지 못했습니다. 새로고침하여 저장 상태를 확인하세요.'; },
            complete: function () { scheduleSave.disabled = false; }
          });
        });
      } else {
        var scheduleFiles = Array.from(document.querySelectorAll('.av-yaml-schedule-file'));
        scheduleFiles.forEach(function (input) {
          input.checked = Array.isArray(scheduled) && scheduled.indexOf(input.value) >= 0;
          input.addEventListener('change', function () {
            scheduleField.value = JSON.stringify(scheduleFiles.filter(function (file) { return file.checked; }).map(function (file) { return file.value; }));
          });
        });
      }
      yamlAll.addEventListener('change', function () {
        yamlFiles.forEach(function (input) { input.checked = yamlAll.checked; });
      });
      yamlFiles.forEach(function (input) {
        input.addEventListener('change', function () {
          yamlAll.checked = yamlFiles.length > 0 && yamlFiles.every(function (file) { return file.checked; });
        });
      });
    }
    var labels = {idle:'대기 중', queued:'실행 대기', running:'실행 중', stopping:'중단 요청됨', stopped:'중단됨', completed:'완료', failed:'오류', interrupted:'연결 중단으로 종료'};
    var status = {}, runId = null, cursor = 0, source = null, connected = false, disposed = false, pending = false;
    var list = window.AvJobList;
    var dryToggle = panel.querySelector('.av-job-dryrun');
    var dryRun = list ? list.dryRun() : false;
    var dryKey = 'fp_av:job_panel:' + panel.dataset.module + ':v1';
    if (!list) {
      try { dryRun = JSON.parse(window.localStorage.getItem(dryKey)) === true; } catch (error) { /* Default OFF. */ }
    }
    function dryButton() {
      if (!dryToggle) return;
      dryToggle.textContent = '드라이런 ' + (dryRun ? 'ON' : 'OFF');
      dryToggle.setAttribute('aria-pressed', String(dryRun));
      dryToggle.className = 'btn btn-sm mr-2 av-job-dryrun ' + (dryRun ? 'btn-warning' : (panel.dataset.module === 'av_yaml' ? 'btn-secondary' : 'btn-outline-secondary'));
      el('start').textContent = isYaml ? (dryRun ? '드라이런 선택 실행' : '선택 실행') : (dryRun ? '드라이런 실행' : '1회 실행');
    }
    if (dryToggle) dryToggle.addEventListener('click', function () {
      if (active() || pending) return;
      dryRun = !dryRun;
      if (list) list.setDryRun(dryRun);
      else {
        try { window.localStorage.setItem(dryKey, JSON.stringify(dryRun)); } catch (error) { /* Storage may be disabled. */ }
      }
      dryButton();
    });
    dryButton();
    function active() { return ['queued', 'running', 'stopping'].indexOf(status.state) >= 0; }
    function buttons() {
      el('start').disabled = active() || pending;
      el('reset').disabled = active() || pending;
      el('stop').disabled = !active() || status.state === 'stopping';
      if (dryToggle) dryToggle.disabled = active() || pending;
      if (isYaml) {
        yamlFiles.concat(yamlRunButtons, [yamlAll]).forEach(function (input) { input.disabled = active() || pending; });
      }
    }
    function clock() {
      if (!status.started_at) { el('time').textContent = ''; return; }
      var seconds = Math.max(0, Math.floor((status.finished_at || Date.now()/1000) - status.started_at));
      el('time').textContent = '경과 ' + Math.floor(seconds/60) + '분 ' + seconds%60 + '초';
    }
    function renderStats() {
      var section = el('stats');
      var stats = status.stats;
      section.hidden = !stats;
      section.textContent = '';
      if (!stats) return;

      function line(parent, text, classes) {
        var row = document.createElement('div');
        row.className = classes || '';
        row.textContent = text;
        parent.appendChild(row);
      }
      function counts(row, dry) {
        var pending = Math.max(0, row.total - row.moved - row.skipped - row.failed - row.checked);
        var items = ['대상 ' + row.total, '이동 ' + row.moved, '건너뜀 ' + row.skipped, '실패 ' + row.failed];
        if (dry || row.checked) items.push('검토 ' + row.checked);
        items.push('미처리 ' + pending);
        return items.join(' | ');
      }

      var jobs = stats.jobs || [];
      var anyDry = jobs.length ? jobs.some(function (job) { return job.dry_run; }) : status.dry_run;
      var mixed = anyDry && jobs.some(function (job) { return !job.dry_run; });
      var dryLabel = anyDry ? (mixed ? ' · 드라이런 포함' : ' · 드라이런') : '';
      line(section, '이번 실행 통계 · ' + (labels[status.state] || status.state) + dryLabel, 'font-weight-bold');
      if (panel.dataset.module === 'av_yaml') {
        var files = new Map();
        jobs.forEach(function (job) {
          if (!files.has(job.yaml_file)) files.set(job.yaml_file, []);
          files.get(job.yaml_file).push(job);
        });
        files.forEach(function (rows, filename) {
          var subtotal = {total:0, moved:0, skipped:0, failed:0, checked:0};
          rows.forEach(function (job) {
            Object.keys(subtotal).forEach(function (key) { subtotal[key] += job[key]; });
          });
          line(section, 'YAML 파일: ' + filename, 'font-weight-bold mt-2');
          line(section, counts(subtotal, rows.some(function (job) { return job.dry_run; })), 'text-muted');
          rows.forEach(function (job) {
            var name = '#' + job.job_index + ' ' + job.job_name + ' / ' + job.module;
            var state = labels[job.state] || job.state;
            line(section, name + ' · ' + state + (job.dry_run ? ' · 드라이런' : ''), 'pl-2 mt-1');
            line(section, counts(job, job.dry_run), 'pl-2 text-muted');
          });
        });
        line(section, '전체 합계 ' + counts(stats, anyDry), 'font-weight-bold mt-2');
      } else {
        line(section, counts(stats, anyDry));
      }
    }
    function render(snapshot) {
      if ((snapshot.status || {}).updated_at < (status.updated_at || 0)) return;
      status = snapshot.status || {};
      if (list) list.observe(status);
      if (runId !== status.run_id) {
        runId = status.run_id;
        cursor = 0;
        el('logs').textContent = '';
      }
      el('state').textContent = labels[status.state] || status.state || '대기 중';
      el('state').className = 'badge av-job-state badge-' + (active() ? 'info' : status.state === 'failed' ? 'danger' : status.state === 'completed' ? 'success' : 'secondary');
      el('stage').textContent = status.stage || '대기 중';
      el('item').textContent = status.item || '';
      var names = {default:'기본 설정', dry_run:'모의 실행', manual_path:'메타 실패 경로 재처리', one_path:'지정 폴더 1회 실행', yaml:'YAML 설정'};
      var jobName = names[status.job_name] || status.job_name;
      el('source').textContent = status.source ? (status.source.endsWith('_yaml') ? 'YAML 작업' : '기본 작업') + (jobName ? ' · ' + jobName : '') + (status.dry_run ? ' · 드라이런' : '') : '';
      var current = Number(status.current) || 0, total = Number(status.total) || 0;
      var percent = total ? Math.min(100, Math.round(current / total * 100)) : 0;
      el('count').textContent = total ? '현재 단계 ' + current + ' / ' + total : (active() ? (status.state === 'queued' ? '실행 대기' : '대상 확인 중') : '대상 없음');
      if (status.state === 'idle') el('count').textContent = '처리 0 / 0';
      el('progress').style.width = (active() && !total ? 100 : percent) + '%';
      el('progress').textContent = total ? percent + '%' : '';
      el('progress').setAttribute('aria-valuenow', percent);
      el('progress').classList.toggle('progress-bar-striped', active());
      el('progress').classList.toggle('progress-bar-animated', active());
      renderStats();
      (snapshot.logs || []).forEach(function (entry) {
        if (entry.id <= cursor) return;
        var line = document.createElement('div');
        line.textContent = entry.message;
        el('logs').appendChild(line);
        cursor = entry.id;
      });
      while (el('logs').children.length > 300) el('logs').removeChild(el('logs').firstChild);
      if (el('autoscroll').checked) el('logs').scrollTop = el('logs').scrollHeight;
      buttons();
      clock();
    }
    function command(name, arg, callback, arg2) {
      var sent = false;
      function deliver(result) {
        if (sent) return;
        sent = true;
        callback(result);
      }
      return $.ajax({
        url: '/' + encodeURIComponent(panel.dataset.package) + '/ajax/' + encodeURIComponent(panel.dataset.module) + '/command',
        type: 'POST', dataType: 'json',
        data: {command:name, arg1:arg || '', arg2:arg2 || '', arg3:''},
        success: deliver,
        error: function(xhr) {
          var result = xhr.responseJSON;
          if (!result && xhr.responseText) {
            try { result = JSON.parse(xhr.responseText); } catch (e) { /* Unknown outcome. */ }
          }
          deliver(result && typeof result === 'object' ? result : {
            ret:'error', error_code:'request_outcome_unknown', error_origin:'unknown', uncertain:true,
            msg:'응답을 확인하지 못했습니다. 다시 실행하지 말고 작업 상태를 확인하세요.'
          });
        }
      });
    }
    function poll() {
      if (disposed) return;
      command('job_status', '', function (snapshot) {
        if (snapshot && snapshot.status) render(snapshot);
      });
    }
    function stream() {
      if (!window.EventSource) { el('connection').textContent = '주기적으로 상태 갱신'; return; }
      source = new EventSource('/' + encodeURIComponent(panel.dataset.package) + '/normal/' + encodeURIComponent(panel.dataset.module) + '/job_stream');
      source.onopen = function () { connected = true; el('connection').textContent = '실시간 연결됨'; };
      source.onmessage = function (event) {
        try { render(JSON.parse(event.data)); } catch (error) { el('connection').textContent = '상태를 다시 확인합니다'; poll(); }
      };
      source.onerror = function () { connected = false; el('connection').textContent = '연결 재시도 중 · 상태 자동 갱신'; };
    }
    function startJob(selectedFiles) {
      if (active() || pending) return;
      if (isYaml && selectedFiles.length === 0) {
        el('notice').textContent = '실행할 YAML 파일을 선택하세요.';
        return;
      }
      pending = true; buttons();
      el('notice').textContent = '실행 요청 중…';
      var pathInput = isYaml ? null : document.getElementById('av-job-path');
      var target = isYaml ? JSON.stringify(selectedFiles) : (pathInput ? pathInput.value : '');
      command('job_start', target, function (result) {
        pending = false;
        el('notice').textContent = result.msg || result.message || '';
        buttons(); poll();
      }, dryToggle ? String(dryRun) : '');
      // Recover the button after a dropped command response; the backend guards duplicates.
      window.setTimeout(function () { pending = false; buttons(); poll(); }, 10000);
    }
    el('start').addEventListener('click', function () {
      startJob(yamlFiles.filter(function (file) { return file.checked; }).map(function (file) { return file.value; }));
    });
    yamlRunButtons.forEach(function (button) {
      button.addEventListener('click', function () { startJob([button.dataset.filename]); });
    });
    el('stop').addEventListener('click', function () {
      el('stop').disabled = true;
      command('job_stop', status.run_id, function (result) {
        el('notice').textContent = result.msg || '';
        poll();
      });
    });
    el('reset').addEventListener('click', function () {
      pending = true; buttons();
      command('job_reset', status.run_id, function (result) {
        pending = false;
        el('notice').textContent = result.msg || '';
        if (result.status) render(result);
        buttons(); poll();
      });
      window.setTimeout(function () { pending = false; buttons(); poll(); }, 10000);
    });
    el('clear').addEventListener('click', function () { el('logs').textContent = ''; });
    poll(); stream();
    function startTimer() {
      return window.setInterval(function () {
        clock();
        if (!connected && !document.hidden) poll();
      }, 5000);
    }
    var timer = startTimer();
    window.addEventListener('pagehide', function () {
      disposed = true;
      window.clearInterval(timer);
      if (source) source.close();
    });
    window.addEventListener('pageshow', function (event) {
      if (!event.persisted) return;
      disposed = false; connected = false;
      poll(); stream(); timer = startTimer();
    });
  });
}());
