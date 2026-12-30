import {useEffect} from 'react';
import {useLocation} from '@docusaurus/router';
import ANCHOR_PAGE from './_anchor-map';

export default function FunctionHashRedirect() {
  const location = useLocation();
  useEffect(() => {
    const raw = location.hash.slice(1);
    if (!raw) {
      return;
    }
    let fragment = raw;
    try {
      fragment = decodeURIComponent(raw);
    } catch {
      // Keep the raw fragment when it is not valid percent-encoding.
    }
    const page = ANCHOR_PAGE[fragment] || ANCHOR_PAGE[raw];
    if (!page) {
      return;
    }
    const base = location.pathname.endsWith('/')
      ? location.pathname
      : `${location.pathname}/`;
    window.location.replace(`${base}${page}/${location.search}${location.hash}`);
  }, [location]);
  return null;
}
