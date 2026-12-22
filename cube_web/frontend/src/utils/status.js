const presentations = {
  partition: {
    pending: ['等待中', 'info'],
    queued: ['已排队', 'info'],
    running: ['运行中', 'primary'],
    retrying: ['重试中', 'primary'],
    staging: ['生成中', 'primary'],
    superseded: ['已被新结果替换', 'info'],
    succeeded: ['已完成', 'success'],
    completed: ['已完成', 'success'],
    partial_failure: ['部分失败', 'warning'],
    manual_required: ['需要人工处理', 'warning'],
    cancel_requested: ['取消中', 'warning'],
    failed: ['失败', 'danger'],
    cancelled: ['已取消', 'info'],
  },
  ingest: {
    pending: ['等待中', 'info'],
    queued: ['已排队', 'info'],
    running: ['运行中', 'primary'],
    completed: ['已完成', 'success'],
    partial_failure: ['部分失败', 'warning'],
    failed: ['失败', 'danger'],
    cancelled: ['已取消', 'info'],
  },
  tile: {
    ready: ['已生成', 'success'],
    failed: ['生成失败', 'danger'],
  },
  scene: {
    discovered: ['已发现', 'info'],
    validated: ['已校验', 'success'],
    ready: ['可处理', 'success'],
    processing: ['处理中', 'primary'],
    completed: ['已完成', 'success'],
    failed: ['失败', 'danger'],
  },
  quality: {
    pending: ['等待中', 'info'],
    queued: ['已排队', 'info'],
    running: ['运行中', 'primary'],
    completed: ['已完成', 'success'],
    failed: ['失败', 'danger'],
    cancelled: ['已取消', 'info'],
    pass: ['通过', 'success'],
    warn: ['告警', 'warning'],
    fail: ['失败', 'danger'],
    error: ['异常', 'danger'],
  },
  publication: {
    pending: ['未发布', 'info'],
    published: ['已发布', 'success'],
    revoked: ['已撤回', 'info'],
    publishing: ['发布中', 'primary'],
    active: ['已发布', 'success'],
    withdrawing: ['撤回中', 'warning'],
    failed: ['失败', 'danger'],
    withdrawn: ['已撤回', 'info'],
    unpublished: ['未发布', 'info'],
  },
};

export function statusPresentation(domain, value) {
  const normalized = String(value || '').toLowerCase();
  const fallback = Object.values(presentations).find((items) => items[normalized])?.[normalized];
  const presentation = presentations[domain]?.[normalized] || fallback;
  if (!presentation) return { label: value || '未知', type: 'info' };
  return { label: presentation[0], type: presentation[1] };
}
