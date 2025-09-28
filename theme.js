const themeToggle = document.getElementById('theme');
themeToggle.addEventListener('change', ()=>{
    if(themeToggle.checked){
        document.body.style.background='#111';
        document.body.style.color='#fff';
    } else {
        document.body.style.background='linear-gradient(135deg,#0f111a,#1a1c2b)';
        document.body.style.color='#e0e0e0';
    }
});
