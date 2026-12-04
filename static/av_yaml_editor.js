(function ($) {
  var editor = null, initialized = false, filename = null, revision = null, baseline = '';
  var loading = false, saving = false, generation = 0, request = null;
  var url;
  var modal = $('#av_yaml_modal');
  var status = $('#av_yaml_status');
  var textarea = $('#av_yaml_text');
  var wrap = $('#av_yaml_wrap');

  function value() { return editor ? editor.getValue() : textarea.val(); }
  function dirty() { return value() !== baseline; }
  function controls() {
    var locked = loading || saving;
    $('#av_yaml_save').prop('disabled', locked || !revision || !dirty());
    $('#av_yaml_reload').prop('disabled', locked);
    if (editor) editor.setReadOnly(locked || !revision);
    else textarea.prop('readonly', locked || !revision);
  }
  function resize() { if (editor) editor.resize(); }
  function updateWrap() {
    var enabled = wrap.is(':checked');
    if (editor) editor.session.setUseWrapMode(enabled);
    else textarea.attr('wrap', enabled ? 'soft' : 'off');
  }
  function initialize() {
    if (initialized) return;
    initialized = true;
    if (!window.ace) {
      $('#av_yaml_code').hide();
      textarea.show();
      updateWrap();
      return;
    }
    editor = window.ace.edit('av_yaml_code');
    editor.setTheme('ace/theme/monokai');
    editor.session.setMode('ace/mode/yaml');
    editor.session.setTabSize(2);
    editor.session.setUseSoftTabs(true);
    updateWrap();
    editor.setShowPrintMargin(false);
    editor.setFontSize(13);
    editor.on('change', controls);
    if (window.ResizeObserver) {
      var observer = new window.ResizeObserver(resize);
      observer.observe(document.getElementById('av_yaml_code'));
    }
  }

  function commandUrl(button) {
    var panel = $(button).closest('.av-job-panel')[0];
    return '/' + encodeURIComponent(panel.dataset.package) + '/ajax/' +
      encodeURIComponent(panel.dataset.module) + '/command';
  }
  function load() {
    if (loading || saving || (dirty() && !confirm('저장하지 않은 편집 내용을 버리고 YAML을 다시 불러오시겠습니까?'))) return;
    loading = true;
    revision = null;
    var current = ++generation;
    controls();
    status.text('YAML 원문을 불러옵니다…');
    request = $.ajax({
      url: url, type: 'POST', dataType: 'json', global: false, cache: false, timeout: 10000,
      data: {command: 'yaml_editor_read', arg1: '', arg2: '', arg3: '', filename: filename},
      success: function (data) {
        if (current !== generation) return;
        if (data.ret !== 'success') {
          status.text(data.msg || 'YAML을 읽지 못했습니다.');
          return;
        }
        if (editor) {
          editor.session.setNewLineMode(data.newline || 'unix');
          editor.setValue(data.content, -1);
        } else textarea.val(data.content);
        baseline = value();
        revision = data.revision;
        status.text(editor ? 'YAML 원문을 불러왔습니다.' : 'Ace를 불러오지 못해 텍스트 모드로 편집합니다.');
        resize();
      },
      error: function () {
        if (current === generation) status.text('파일을 읽지 못했습니다. 연결을 확인한 뒤 다시 불러와주세요.');
      },
      complete: function () {
        if (current !== generation) return;
        loading = false;
        request = null;
        controls();
      }
    });
  }

  $(document).on('click', '.av-job-yaml-edit', function () {
    if (filename !== null) return;
    filename = this.dataset.filename;
    url = commandUrl(this);
    initialize();
    if (editor) editor.setValue('', -1);
    else textarea.val('');
    baseline = value();
    $('#av_yaml_title').text('YAML 편집 · ' + filename);
    modal.modal('show');
    load();
  });
  $('#av_yaml_reload').on('click', load);
  textarea.on('input', controls);
  wrap.on('change', updateWrap);
  modal.on('shown.bs.modal', function () {
    resize();
    if (editor) editor.focus();
  });
  modal.on('hide.bs.modal', function (event) {
    if (saving || (dirty() && !confirm('저장하지 않은 YAML 변경사항을 버리고 닫으시겠습니까?'))) {
      event.preventDefault();
      return;
    }
    generation++;
    if (request) request.abort();
    request = null;
    loading = false;
    filename = null;
    revision = null;
    baseline = value();
    controls();
  });
  modal.find('.av-yaml-fullscreen-btn').on('click', function () {
    var dialog = modal.find('.modal-dialog').toggleClass('av-yaml-fullscreen');
    var maximized = dialog.hasClass('av-yaml-fullscreen');
    $(this).attr('aria-pressed', String(maximized)).find('i')
      .toggleClass('fa-expand', !maximized).toggleClass('fa-compress', maximized);
    window.setTimeout(resize, 200);
  });
  $('#av_yaml_save').on('click', function () {
    if (loading || saving || !revision || !dirty()) return;
    saving = true;
    var current = generation, content = value();
    controls();
    status.text('YAML 문법과 외부 변경을 확인하고 저장합니다…');
    request = $.ajax({
      url: url, type: 'POST', dataType: 'json', global: false, timeout: 10000,
      data: {command: 'yaml_editor_save', arg1: '', arg2: '', arg3: '', filename: filename, content: content, revision: revision},
      success: function (data) {
        if (current !== generation) return;
        status.text(data.msg || '저장 결과를 확인하지 못했습니다.');
        if (data.ret === 'success' && data.revision) {
          revision = data.revision;
          baseline = content;
        }
      },
      error: function () {
        if (current === generation) status.text('저장 결과를 확인하지 못했습니다. 편집 내용은 유지됩니다. 서버의 저장 여부를 확인한 뒤 다시 시도해주세요.');
      },
      complete: function () {
        if (current !== generation) return;
        saving = false;
        request = null;
        controls();
      }
    });
  });
})($);
