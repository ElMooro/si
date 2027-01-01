import io, sys, contextlib
def go(*a):
    sys.argv = ["x"] + list(a); f = io.StringIO()
    import lessons_record as LR
    with contextlib.redirect_stdout(f): LR.main()
    return f.getvalue()
