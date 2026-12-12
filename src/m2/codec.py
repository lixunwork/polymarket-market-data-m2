"""Bounded independent segment compression; stdlib gzip or system libzstd.

The small ctypes binding is an evaluation implementation, not a finalized
production dependency. No subprocess per segment and no unbounded decompression.
"""
from __future__ import annotations
import ctypes as C
import ctypes.util
import gzip
import struct
import zlib
from functools import lru_cache

COMPRESSED_MAGIC = b'M2CMP\x01\n'
COMPRESSED_HEADER = struct.Struct('>BQ')  # codec id, exact logical bytes
CODECS = {'none':0, 'gzip3':1, 'zstd1':2, 'zstd3':3, 'zstd5':4}
MAX_LOGICAL = 64 * 1024**2
MAX_STORED = MAX_LOGICAL + MAX_LOGICAL//10 + 1024**2

@lru_cache(maxsize=1)
def libzstd():
    name = ctypes.util.find_library('zstd')
    if not name:
        raise RuntimeError('libzstd unavailable; install only with operator approval')
    lib = C.CDLL(name)
    for fn, args, rest in [
        ('ZSTD_compressBound',[C.c_size_t],C.c_size_t),
        ('ZSTD_compress',[C.c_void_p,C.c_size_t,C.c_void_p,C.c_size_t,C.c_int],C.c_size_t),
        ('ZSTD_decompress',[C.c_void_p,C.c_size_t,C.c_void_p,C.c_size_t],C.c_size_t),
        ('ZSTD_getFrameContentSize',[C.c_void_p,C.c_size_t],C.c_ulonglong),
        ('ZSTD_findFrameCompressedSize',[C.c_void_p,C.c_size_t],C.c_size_t),
        ('ZSTD_isError',[C.c_size_t],C.c_uint),
        ('ZSTD_getErrorName',[C.c_size_t],C.c_char_p),
        ('ZSTD_versionString',[],C.c_char_p),
    ]:
        f=getattr(lib,fn); f.argtypes=args; f.restype=rest
    return lib

def checked(lib,n):
    if lib.ZSTD_isError(n):
        raise ValueError('zstd: '+lib.ZSTD_getErrorName(n).decode('ascii','replace'))
    return n

def pack(raw:bytes, codec:str):
    if codec not in CODECS or not 0<len(raw)<=MAX_LOGICAL:
        raise ValueError('invalid codec or logical segment size')
    if codec=='none': return raw
    if codec=='gzip3': body=gzip.compress(raw,compresslevel=3,mtime=0)
    else:
        lib=libzstd(); bound=lib.ZSTD_compressBound(len(raw))
        out=C.create_string_buffer(bound)
        n=checked(lib,lib.ZSTD_compress(out,bound,raw,len(raw),int(codec[-1])))
        body=out.raw[:n]
    result=COMPRESSED_MAGIC+COMPRESSED_HEADER.pack(CODECS[codec],len(raw))+body
    if len(result)>MAX_STORED: raise ValueError('stored segment exceeds hard limit')
    return result

def unpack(stored:bytes):
    if len(stored)>MAX_STORED or not stored.startswith(COMPRESSED_MAGIC):
        raise ValueError('invalid compressed segment')
    offset=len(COMPRESSED_MAGIC)
    if len(stored)<offset+COMPRESSED_HEADER.size: raise ValueError('truncated compressed header')
    cid,n=COMPRESSED_HEADER.unpack_from(stored,offset)
    if not 0<n<=MAX_LOGICAL or cid not in (1,2,3,4): raise ValueError('invalid compressed bounds/codec')
    body=stored[offset+COMPRESSED_HEADER.size:]
    if cid==1:
        obj=zlib.decompressobj(wbits=31)
        try: raw=obj.decompress(body,n+1)
        except zlib.error as e: raise ValueError('gzip: '+str(e)) from e
        if len(raw)!=n or not obj.eof or obj.unused_data or obj.unconsumed_tail:
            raise ValueError('gzip length, termination or trailing bytes mismatch')
    else:
        lib=libzstd()
        if checked(lib,lib.ZSTD_findFrameCompressedSize(body,len(body)))!=len(body):
            raise ValueError('zstd trailing bytes or multiple frames')
        if lib.ZSTD_getFrameContentSize(body,len(body))!=n:
            raise ValueError('zstd declared size mismatch')
        out=C.create_string_buffer(n)
        actual=checked(lib,lib.ZSTD_decompress(out,n,body,len(body)))
        if actual!=n: raise ValueError('zstd decoded size mismatch')
        raw=out.raw
    return raw
