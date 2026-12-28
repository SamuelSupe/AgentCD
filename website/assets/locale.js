const english = document.documentElement.lang === 'en'
export const t = (zh, en) => english ? en : zh
export const root = new URL('../', import.meta.url).pathname.replace(/\/$/, '')
export const prefix = root + t('/zh', '')
export const language = document.querySelector('.language')
